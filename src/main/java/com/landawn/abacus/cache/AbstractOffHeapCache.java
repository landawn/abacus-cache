/*
 * Copyright (C) 2025 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.cache;

import java.io.ByteArrayInputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Array;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Queue;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.cache.OffHeapCacheStats.MinMaxAvg;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.parser.JsonParser;
import com.landawn.abacus.parser.JsonSerConfig;
import com.landawn.abacus.parser.Parser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.type.ByteBufferType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ByteArrayOutputStream;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.MutableChar;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Numbers;
import com.landawn.abacus.util.Objectory;
import com.landawn.abacus.util.u;
import com.landawn.abacus.util.function.TriFunction;
import com.landawn.abacus.util.function.TriPredicate;

/**
 * Abstract base class for off-heap caches that store serialized values in native memory outside
 * the JVM heap, with optional spill-over to a disk-backed {@link OffHeapStore}. Concrete
 * subclasses supply the native-memory primitives: {@link OffHeapCache} uses
 * {@code sun.misc.Unsafe} and {@link ForeignMemoryOffHeapCache} uses the Foreign Function &amp;
 * Memory API ({@code java.lang.foreign}).
 *
 * <p><b>Memory model.</b> The configured capacity is divided into fixed 1 MB segments
 * ({@link #SEGMENT_SIZE}). Each segment is dynamically dedicated to one slot size — any multiple
 * of the 64-byte {@link #MIN_BLOCK_SIZE} up to {@code maxBlockSize} — and carved into equal slots
 * of that size. A value whose serialized form fits in {@code maxBlockSize} occupies a single slot
 * of the smallest sufficient size class; a larger value is split into {@code maxBlockSize}-sized
 * chunks, each in its own slot (the final, possibly smaller chunk uses the smallest sufficient
 * class). A segment whose slots are all freed is reclaimed &mdash; by an allocation that finds no
 * free segment, a put or promotion that gives back slots it could not use, the periodic
 * maintenance pass, a vacate pass, or {@link #clear()} &mdash; and can then be re-dedicated to a
 * different slot size. A value that could not be placed even in an otherwise empty region &mdash;
 * because its serialized form, or the whole segments its slot-rounded chunks require, exceed the
 * capacity &mdash; never attempts in-memory placement.
 *
 * <p><b>Concurrency.</b> Four mechanisms, with the lock order map bin &rarr; entry monitor
 * &rarr; allocator lock (no code path acquires them in any other order):
 * <ul>
 * <li>Entries live in a {@link ConcurrentHashMap}; every same-key mutation (put, disk spill,
 *     promotion, removal) runs inside the map's atomic per-key {@code compute} or
 *     {@code computeIfPresent}, so no two mutations of one key can interleave. Only
 *     {@link #close()} detaches the entire index, under the lifecycle write lock.</li>
 * <li>Each entry has an inline reader-writer lock guarding its resources: concurrent readers copy
 *     native memory (or fetch store bytes) in parallel under a shared read hold, while writers
 *     (same-key mutations, promotions, and retirements) acquire the entry's monitor and wait for
 *     in-flight readers to drain before overwriting or freeing resources. A reader that finds its
 *     entry already retired follows the key to the replacing entry.</li>
 * <li>A cache-wide read-write lock makes {@link #close()} (write side) mutually exclusive with
 *     all in-flight operations that touch native memory or the store (read side), so neither is
 *     ever released underneath one. (Heap-only probes such as {@code containsKey}, {@code size},
 *     {@code keySet}, and {@code stats} do not take it.)</li>
 * <li>A single allocator lock serializes all segment/slot bookkeeping.</li>
 * </ul>
 *
 * <p><b>Expiration.</b> Each entry carries an {@link ActivityPrint} with its TTL and idle timeout
 * (non-positive put arguments mean "no limit" per the {@link Cache} contract and are stored as
 * {@link Long#MAX_VALUE}). Expiry is enforced lazily on
 * access and, when {@code evictDelay > 0}, by a periodic maintenance pass that also reclaims
 * empty segments.
 *
 * <p><b>Memory pressure.</b> When slot allocation fails for a value that could fit, the put
 * falls back to the disk store when one is configured. If no store absorbs the value — because
 * none is configured, because the {@code storeSelector} restricted the value to memory, or
 * because the store write was rejected — the put normally returns {@code false}. It schedules
 * an asynchronous vacate pass unless one is pending or one finished within the last 3 seconds.
 * If the shared executor rejects the task, the put throws {@link RejectedExecutionException}
 * and a later put can retry scheduling. A store write that throws also schedules the pass. The put
 * rethrows the store's failure with the first scheduling failure of each type suppressed, even if
 * the store reuses its exception across calls. Failures after a successful write do not trigger
 * eviction. The pass first removes expired memory-resident entries, then evicts
 * least-recently-accessed ones until about
 * {@code vacatingFactor} of the memory-resident entries present when it started are gone (expired
 * ones included), and reclaims the now-empty segments.
 *
 * <p><b>Disk tier.</b> With an {@link OffHeapStore} configured, values that cannot be placed in
 * memory (or that the {@code storeSelector} routes to disk) are written to the store under the
 * cache key. The store write and the entry installation happen inside the same per-key atomic
 * operation; a failed or throwing write leaves the prior mapping and its bytes untouched (the
 * {@link OffHeapStore#put} contract guarantees the prior bytes are unchanged on failure). Reads
 * may optionally be promoted back into memory via the configured
 * {@code testerForLoadingItemFromDiskToMemory}, except values the {@code storeSelector} routed
 * disk-only ({@code 2}) when they were put or values too large to fit in the native region: those
 * always stay on disk (the routing decision is recorded with the entry, so the selector is not called again on reads). Promotion preserves the entry's original TTL
 * deadline, latest access time, idle limit, and access count. If either expiration limit is
 * exceeded while promotion is copying the bytes, the copy is discarded.
 * If deleting a retired entry's bytes fails, the cache retains its key for cleanup on
 * {@link #clear()} or {@link #close()}. Use immutable keys so that retries still address
 * the same store record and can detect a newer mapping.
 *
 * <p><b>Value handling.</b> {@code byte[]} values are stored raw (exactly {@code array.length}
 * bytes); {@link ByteBuffer} values store the bytes from index 0 up to the current position
 * (position, limit, and mark are left untouched). All buffer inputs, including direct, read-only,
 * and file-mapped buffers, read back as independent writable, array-backed heap buffers whose position
 * and limit both equal the number of stored bytes. Call {@code flip()} before reading. The returned
 * buffer uses {@link java.nio.ByteOrder#BIG_ENDIAN} regardless of the input's order. Use {@code ByteBuffer} as the
 * cache's buffer value type; {@code V = MappedByteBuffer} is unsupported because the
 * {@link java.nio.MappedByteBuffer} subtype is not preserved. All other types go through the configured
 * serializer/deserializer, defaulting to Kryo when available, otherwise JSON. If Kryo is installed
 * but cannot initialize, the first use of the JSON fallback triggers a warning after the cache
 * releases its lifecycle lock. Both paired defaults preserve nanoseconds in top-level timestamps
 * and timestamp arrays. With only one custom callback the other
 * uses the ordinary Kryo or JSON parser format for compatibility. In JSON, erased type arguments
 * are unavailable, so collection and map elements come back in their JSON-native forms.
 * JDK collection and map classes the parser cannot instantiate come back as an instantiable class
 * implementing the same collection/map interfaces where possible. Custom sort orders are lost.
 * For example, an {@code EnumSet<TimeUnit>} reads back as a {@code Set<String>}. For disk reads that
 * may be promoted to memory, the deserializer receives a private copy so even an in-place decoder
 * cannot alter the bytes installed in the memory tier.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @see OffHeapCache
 * @see ForeignMemoryOffHeapCache
 * @see OffHeapCacheStats
 * @see OffHeapStore
 */
abstract class AbstractOffHeapCache<K, V> extends AbstractCache<K, V> {

    /** Default fraction of entries evicted by a vacate pass triggered by memory pressure. */
    static final float DEFAULT_VACATING_FACTOR = 0.2f;

    /** Default delay in milliseconds between periodic maintenance runs for convenience constructors. */
    static final long DEFAULT_EVICT_DELAY = 3000L;

    private static final boolean KRYO_AVAILABLE = ParserFactory.isKryoParserAvailable();

    private static final Type<byte[]> BYTE_ARRAY_TYPE = N.typeOf(byte[].class);

    private static final Type<ByteBuffer> BYTE_BUFFER_TYPE = N.typeOf(ByteBuffer.class);

    private static final JsonParser JSON_PARSER = KRYO_AVAILABLE ? null : ParserFactory.createJsonParser();

    private static final JsonSerConfig JSON_TEMPORAL_TEXT = KRYO_AVAILABLE ? null : JsonSerConfig.create().setDateTimeFormat(null);

    private static final byte[] WRAPPED_ARRAY_PREFIX = "{\"values\":".getBytes(StandardCharsets.US_ASCII);

    /**
     * A user-supplied reader or writer may rely on the original parser format. In particular,
     * a plain Kryo reader can mistake a precise timestamp's marker for epoch zero. Initialize
     * the additional parser lazily and retryably on the first non-raw value needing the missing
     * callback so a transient initialization failure is never permanently cached as a class error.
     */
    private static final class PlainCodec {
        private static volatile Parser<?, ?> plainParser;

        private static Parser<?, ?> parser() {
            if (!KRYO_AVAILABLE) {
                return JSON_PARSER;
            }

            Parser<?, ?> parser = plainParser;
            if (parser == null) {
                synchronized (PlainCodec.class) {
                    parser = plainParser;
                    if (parser == null) {
                        parser = ParserFactory.createKryoParser();
                        plainParser = parser;
                    }
                }
            }

            return parser;
        }

        static void serialize(final Object value, final ByteArrayOutputStream output) {
            parser().serialize(value, output);
        }

        @SuppressWarnings("unchecked")
        static <T> T deserialize(final byte[] bytes, final Type<T> type) {
            final Parser<?, ?> parser = parser();
            return KRYO_AVAILABLE ? parser.deserialize(new ByteArrayInputStream(bytes), type.javaType())
                    : (T) deserializePlainJson(parser, bytes, type.javaType());
        }
    }

    // Resolve the cache's Kryo registrations only on the first typed value. Raw bytes and
    // pairs of custom callbacks never need that parser, even when Kryo is installed.
    static final BiConsumer<Object, ByteArrayOutputStream> SERIALIZER = KRYO_AVAILABLE ? (value, output) -> CacheKryo.sharedParser().serialize(value, output)
            : AbstractOffHeapCache::serializeJsonFallback;

    /** The JSON fallback preserves date precision and escapes text values that the parser otherwise writes as raw UTF-8. */
    private static void serializeJsonFallback(final Object value, final ByteArrayOutputStream output) {
        // The type factory can record a Date or Timestamp subclass as its JDK base type.
        // Match that recorded type or the reader will expect numbers where the writer emitted ISO text.
        final Class<?> type = value instanceof Date ? N.typeOf(value.getClass()).javaType() : value.getClass();
        final Class<?> elementType = arrayElementType(type);
        if (isMillisecondDate(type)) {
            // Numeric storage avoids the JSON formatter's four-digit year limit for SQL dates and times.
            JSON_PARSER.serialize(((Date) value).getTime(), output);
        } else if (elementType == Timestamp.class) {
            // Reuse a single token buffer for every timestamp, including in nested arrays.
            writeJsonTimestamp(value, type.isArray() && type.componentType().isArray(), new StringBuilder(33), output);
        } else if (type.isArray() && (elementType == Instant.class || elementType == OffsetDateTime.class || elementType == ZonedDateTime.class)) {
            // Array elements default to epoch milliseconds, losing nanoseconds and zone
            // information and overflowing for Instant.MIN/MAX. A null format selects
            // the same full-precision text used by the top-level scalar writer.
            JSON_PARSER.serialize(value, JSON_TEMPORAL_TEXT, output);
        } else if (value instanceof final Object[] array && wrapsJsonNull(elementType) && hasAmbiguousJsonNull(array)) {
            // A null element, an empty optional and a present null all serialize as JSON null.
            // Mark this encoding as an object so legacy arrays still use their original reader.
            output.write(WRAPPED_ARRAY_PREFIX, 0, WRAPPED_ARRAY_PREFIX.length);
            JSON_PARSER.serialize(wrapJsonValue(value), output);
            output.write('}');
        } else if (wrapJsonScalar(type)) {
            // The top-level writer replaces lone UTF-16 surrogates with '?' and writes both
            // Optional.empty() and Optional.of("") as zero bytes. An array element uses JSON
            // escaping and retains the token type. Reserve [] for Nullable.empty() so [null]
            // can represent a present null.
            JSON_PARSER.serialize(wrapJsonValue(value), output);
        } else {
            JSON_PARSER.serialize(value, output);
        }
    }

    private static boolean isMillisecondDate(final Class<?> type) {
        return type == Date.class || type == java.sql.Date.class || type == java.sql.Time.class;
    }

    private static Class<?> arrayElementType(Class<?> type) {
        while (type.isArray()) {
            type = type.componentType();
        }
        return type;
    }

    private static boolean wrapJsonScalar(final Class<?> type) {
        return type == String.class || type == Character.class || type == StringBuilder.class || type == StringBuffer.class || type == MutableChar.class
                || type == java.util.Optional.class || type == u.Optional.class || type == u.OptionalChar.class || type == u.Nullable.class
                || type == Holder.class;
    }

    private static boolean wrapsJsonNull(final Class<?> type) {
        return type == Holder.class || (!type.isPrimitive() && N.typeOf(type).isOptionalOrNullable());
    }

    // Retain the compact, ordinary JSON array whenever it round-trips. In particular,
    // an array of non-null optionals needs no extra array allocation per element.
    private static boolean hasAmbiguousJsonNull(final Object[] array) {
        // The ordinary parser already preserves null subarrays, including jagged rows.
        final boolean leaf = !array.getClass().componentType().isArray();
        for (final Object value : array) {
            if ((leaf && value == null) || (value instanceof final Holder<?> holder && holder.isNull())
                    || (value instanceof final u.Nullable<?> nullable && nullable.isPresent() && nullable.isNull())
                    || (value instanceof final Object[] row && hasAmbiguousJsonNull(row))) {
                return true;
            }
        }
        return false;
    }

    // Reserve bare false for a null element or row. All actual values, including false,
    // are enclosed in arrays. A missing element, which the parser reads as null, is invalid.
    private static Object[] wrapJsonValue(final Object value) {
        if (value instanceof final Object[] values) {
            final Object[] result = new Object[values.length];
            for (int i = 0; i < values.length; i++) {
                result[i] = values[i] == null ? Boolean.FALSE : wrapJsonValue(values[i]);
            }
            return result;
        }
        return value instanceof final u.Nullable<?> nullable && !nullable.isPresent() ? new Object[0] : new Object[] { value };
    }

    private static ByteArrayInputStream jsonArrayInput(final byte[] bytes, final boolean wrappedArray) {
        final int start = wrappedArray ? WRAPPED_ARRAY_PREFIX.length : 0;
        final int end = wrappedArray ? bytes.length - 1 : bytes.length;
        // The parser also accepts bare tokens as singleton arrays. Only a bracketed array
        // can be our writer's output, and a bare null must never become a valid [null].
        if (end - start < 2 || bytes[start] != '[' || bytes[end - 1] != ']'
                || (wrappedArray && (bytes[end] != '}' || !Arrays.equals(bytes, 0, start, WRAPPED_ARRAY_PREFIX, 0, start)))) {
            throw new IllegalArgumentException("Expected a JSON array for the cached value");
        }
        return new ByteArrayInputStream(bytes, start, end - start);
    }

    private static void writeJsonTimestamp(final Object value, final boolean allowMillis, final StringBuilder token, final ByteArrayOutputStream output) {
        if (value instanceof final Object[] row) {
            output.write('[');
            for (int i = 0; i < row.length; i++) {
                if (i > 0) {
                    output.write(',');
                    output.write(' ');
                }
                writeJsonTimestamp(row[i], allowMillis, token, output);
            }
            output.write(']');
            return;
        }

        if (value == null) {
            token.append("null");
        } else {
            final Timestamp timestamp = (Timestamp) value;
            final long millis = timestamp.getTime();
            final int nanos = timestamp.getNanos();
            // Older readers expect bare milliseconds only in nested arrays. Comparing the
            // whole fraction also catches setNanos() wrapping getTime() across a long boundary.
            if (allowMillis && Math.floorMod(millis, 1000) * 1_000_000 == nanos) {
                token.append(millis);
            } else {
                // The midpoint of either boundary second is always representable.
                token.append('[').append(millis - nanos / 1_000_000 + 500).append(", ").append(nanos).append(']');
            }
        }
        for (int i = 0, length = token.length(); i < length; i++) {
            output.write(token.charAt(i));
        }
        token.setLength(0);
    }

    /**
     * Reads the numeric JSON shapes emitted by the paired date codecs.
     * The general parser accepts Java literals (+1, 01, 1L) and coerces some missing
     * elements to null. Parse ASCII tokens directly from the cache's byte array so
     * a large timestamp array needs no second full-sized buffer for a String.
     */
    private static final class JsonDateReader {
        private final byte[] input;
        private int pos;

        JsonDateReader(final byte[] bytes) {
            input = bytes;
        }

        Object read(final Class<?> type) {
            final Object result;
            if (type == Timestamp.class) {
                result = timestamp();
            } else if (type.isArray()) {
                // Earlier writers used the general JSON parser (bare epoch milliseconds)
                // for nested arrays only. Keep the original strict pair format for Timestamp[].
                result = timestamps(type.componentType(), type != Timestamp[].class);
            } else {
                final long millis = integer();
                result = type == Date.class ? new Date(millis) : type == java.sql.Date.class ? new java.sql.Date(millis) : new java.sql.Time(millis);
            }
            skipWhitespace();
            if (pos != input.length) {
                throw invalid();
            }
            return result;
        }

        private Object[] timestamps(final Class<?> component, final boolean allowMillis) {
            expect('[');
            if (take(']')) {
                return (Object[]) Array.newInstance(component, 0);
            }

            final List<Object> values = new ArrayList<>();
            do {
                skipWhitespace();
                if (pos <= input.length - 4 && input[pos] == 'n' && input[pos + 1] == 'u' && input[pos + 2] == 'l' && input[pos + 3] == 'l') {
                    pos += 4;
                    values.add(null);
                } else if (component.isArray()) {
                    values.add(timestamps(component.componentType(), allowMillis));
                } else if (allowMillis && pos < input.length && input[pos] != '[') {
                    values.add(new Timestamp(integer()));
                } else {
                    values.add(timestamp());
                }
            } while (take(','));
            expect(']');
            return values.toArray((Object[]) Array.newInstance(component, values.size()));
        }

        private Timestamp timestamp() {
            expect('[');
            final long midpoint = integer();
            expect(',');
            final long nanos = integer();
            expect(']');
            if (Math.floorMod(midpoint, 1000) != 500 || nanos < 0 || nanos >= 1_000_000_000) {
                throw invalid();
            }
            final Timestamp value = new Timestamp(midpoint);
            value.setNanos((int) nanos);
            return value;
        }

        private long integer() {
            final boolean negative = take('-');
            final int digits = pos;
            // Accumulate as a negative number so Long.MIN_VALUE remains representable.
            final long limit = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
            long value = 0;
            while (pos < input.length && input[pos] >= '0' && input[pos] <= '9') {
                final int digit = input[pos++] - '0';
                if (value < Long.MIN_VALUE / 10 || value * 10 < limit + digit) {
                    throw invalid();
                }
                value = value * 10 - digit;
            }
            if (pos == digits || (pos - digits > 1 && input[digits] == '0')) {
                throw invalid();
            }
            return negative ? value : -value;
        }

        private void expect(final char token) {
            if (!take(token)) {
                throw invalid();
            }
        }

        private boolean take(final char token) {
            skipWhitespace();
            if (pos == input.length || input[pos] != token) {
                return false;
            }
            pos++;
            return true;
        }

        private void skipWhitespace() {
            while (pos < input.length) {
                final byte ch = input[pos];
                if (ch != ' ' && ch != '\t' && ch != '\n' && ch != '\r') {
                    return;
                }
                pos++;
            }
        }

        private IllegalArgumentException invalid() {
            return new IllegalArgumentException("Invalid JSON date or timestamp at offset " + pos);
        }
    }

    /**
     * Default deserializer used when no custom deserializer is configured.
     * Returns the raw bytes for {@code byte[]} types, reconstructs a writable, array-backed heap
     * {@link ByteBuffer} for buffer types, and otherwise uses the matching Kryo or JSON decoder.
     */
    static final BiFunction<byte[], Type<?>, Object> DESERIALIZER = (bytes, type) -> {
        if (type.isPrimitiveByteArray()) {
            return bytes;
        } else if (type.isByteBuffer()) {
            return ByteBufferType.valueOf(bytes);
        } else if (KRYO_AVAILABLE) {
            return CacheKryo.sharedParser().deserialize(new ByteArrayInputStream(bytes), type.javaType());
        } else {
            return deserializeJsonFallback(JSON_PARSER, bytes, type);
        }
    };

    /**
     * Decodes the paired JSON defaults, including the private representations for dates, timestamps,
     * text and optional values. Date subclasses may be recorded as their standard JDK base types.
     */
    static Object deserializeJsonFallback(final Parser<?, ?> jsonParser, final byte[] bytes, final Type<?> type) {
        final Class<?> rawType = type.javaType();
        final Class<?> elementType = arrayElementType(rawType);
        if (isMillisecondDate(rawType) || elementType == Timestamp.class) {
            return new JsonDateReader(bytes).read(rawType);
        } else if (rawType.isArray() && bytes.length > 0 && bytes[0] == '{' && wrapsJsonNull(elementType)) {
            // Reading lists preserves the distinction between 1 and [1], and never needs
            // a synthetic array class one dimension deeper than the stored value.
            return unwrapJsonArray(jsonParser.deserialize(jsonArrayInput(bytes, true), List.class), rawType);
        } else if (wrapJsonScalar(rawType)) {
            // For wrappers that can hold null, parse the element itself so a JSON null
            // does not turn into a missing holder or an empty Nullable.
            final Class<?> arrayType = rawType == u.Nullable.class || rawType == Holder.class ? Object[].class : rawType.arrayType();
            final Object[] items = (Object[]) jsonParser.deserialize(jsonArrayInput(bytes, false), arrayType);
            if (rawType == u.Nullable.class && items != null && items.length == 0) {
                return u.Nullable.empty();
            }
            if (items == null || items.length != 1) {
                throw new IllegalArgumentException("Expected a single JSON cache value");
            }
            if (rawType == u.Nullable.class) {
                return u.Nullable.of(items[0]);
            } else if (rawType == Holder.class) {
                return Holder.of(items[0]);
            }
            return items[0];
        }

        return deserializePlainJson(jsonParser, bytes, rawType);
    }

    private static Object[] unwrapJsonArray(final List<?> items, final Class<?> type) {
        if (items == null) {
            throw new IllegalArgumentException("Expected a JSON array for the cached value");
        }
        final Class<?> component = type.componentType();
        final Type<?> wrapper = component.isArray() ? null : N.typeOf(component);
        final Object[] result = (Object[]) Array.newInstance(component, items.size());
        for (int i = 0; i < result.length; i++) {
            final Object item = items.get(i);
            if (Boolean.FALSE.equals(item)) {
                continue;
            }
            if (!(item instanceof final List<?> values)) {
                throw new IllegalArgumentException("Expected a wrapped JSON cache element");
            }
            if (component.isArray()) {
                result[i] = unwrapJsonArray(values, component);
            } else if (component == u.Nullable.class && values.isEmpty()) {
                result[i] = u.Nullable.empty();
            } else if (values.size() == 1) {
                result[i] = component == u.Nullable.class ? u.Nullable.of(values.getFirst()) : wrapper.valueOf(values.getFirst());
            } else {
                throw new IllegalArgumentException("Expected a single JSON cache value");
            }
        }
        return result;
    }

    /**
     * Deserializes a plain JSON value when Kryo is unavailable, resolving enum constants and
     * mapping JDK collection and map classes the JSON parser cannot instantiate (non-public wrappers
     * and immutable collections such as {@code List.of(...)}, abstract classes such as
     * {@code EnumSet}, and classes without a public no-argument constructor such as {@code EnumMap})
     * to an instantiable JDK class implementing all of their collection/map interfaces, preferring
     * insertion-ordered ones ({@code ArrayList}, {@code LinkedHashSet}, {@code LinkedHashMap}, then
     * sorted or concurrent ones). For arrays of abstract collection classes or interfaces,
     * the reader restores the declared array type when it can find a concrete subtype.
     * For example, it reads an {@code AbstractSequentialList[]} through {@code LinkedList[]}
     * and a {@code SequencedSet[]} through {@code LinkedHashSet[]}.
     *
     * <p>Best effort beyond the runtime class: the cache records only a value's runtime class, whose
     * type arguments are erased, so the elements of a collection or map value (including collections
     * held in an array value) come back in their JSON-native forms ({@code String}, numbers,
     * {@code Boolean}, {@code List}, {@code Map}). For example, an {@code EnumSet<TimeUnit>} reads
     * back as a {@code LinkedHashSet<String>}, an {@code EnumMap} as a {@code LinkedHashMap} with
     * {@code String} keys, and an {@code EnumSet<?>[]} as a {@code LinkedHashSet<?>[]}. An array otherwise keeps its component type
     * ({@code TimeUnit[]} round-trips) and a bean's properties keep their declared generic types. For
     * such values, configure a serializer/deserializer, or put Kryo on the classpath and let it
     * initialize, which on current JDKs needs {@code --add-opens=java.base/java.io=ALL-UNNAMED}.
     */
    private static Object deserializePlainJson(final Parser<?, ?> jsonParser, final byte[] bytes, final Class<?> rawType) {
        if (Enum.class.isAssignableFrom(rawType)) {
            final Class<?> enumType = rawType.isEnum() ? rawType : rawType.getSuperclass();
            // Not Enum.valueOf: it knows only constant names, but the JSON writer emits a constant's
            // JSON name (@JsonXmlField, @JSONField or @JsonProperty), which the enum's own Type
            // resolves, together with ordinals and annotated values.
            return N.typeOf(enumType).valueOf(readJsonScalar(jsonParser, bytes));
        }

        final Class<?> targetType = JsonTargetClasses.INSTANCE.get(rawType);
        final Object value = jsonParser.deserialize(new ByteArrayInputStream(bytes), targetType);
        return targetType == rawType ? value : restoreDeclaredArrayType(value, rawType);
    }

    /**
     * Copies an array read with a stand-in component type into an array of the declared type, when
     * every element fits it, so the result accepts every implementation of the declared component
     * type: a {@code SequencedCollection<?>[]} left as the {@code ArrayList[]} it was read as would
     * reject other implementations with {@code ArrayStoreException}. An array
     * whose stand-in type does not fit the declared one (e.g. {@code LinkedHashSet[]} for {@code EnumSet[]}) is
     * returned as read. Nested arrays are restored at every level.
     */
    private static Object restoreDeclaredArrayType(final Object value, final Class<?> declaredType) {
        if (value == null || !declaredType.isArray() || value.getClass() == declaredType || !declaredType.isInstance(value)) {
            return value;
        }

        final Class<?> componentType = declaredType.getComponentType();
        final int length = Array.getLength(value);
        final Object restored = Array.newInstance(componentType, length);

        for (int i = 0; i < length; i++) {
            Array.set(restored, i, restoreDeclaredArrayType(Array.get(value, i), componentType));
        }

        return restored;
    }

    /**
     * Decodes a top-level JSON scalar (a quoted string, with any escapes, or a bare token such as a
     * number) by parsing it as the only element of a JSON array.
     *
     * @throws IllegalArgumentException if {@code bytes} do not hold exactly one JSON scalar
     */
    private static String readJsonScalar(final Parser<?, ?> jsonParser, final byte[] bytes) throws IllegalArgumentException {
        final byte[] array = new byte[bytes.length + 2];
        array[0] = '[';
        System.arraycopy(bytes, 0, array, 1, bytes.length);
        array[array.length - 1] = ']';

        final String[] tokens = jsonParser.deserialize(new ByteArrayInputStream(array), String[].class);

        if (tokens == null || tokens.length != 1) {
            throw new IllegalArgumentException("Expected a single JSON enum token, but found: " + new String(bytes, StandardCharsets.UTF_8));
        }

        return tokens[0];
    }

    /**
     * Only the JSON fallback needs these mappings. Cache reflective constructor checks by
     * class, without retaining application class loaders or initializing them on Kryo reads.
     */
    private static final class JsonTargetClasses extends ClassValue<Class<?>> {
        private static final JsonTargetClasses INSTANCE = new JsonTargetClasses();

        // The parser already supports these interfaces as array components. For newer
        // interfaces (SequencedSet, TransferQueue, etc.) it needs a concrete component.
        private static final Set<Class<?>> READABLE_INTERFACES = Set.of(Collection.class, List.class, Set.class, SortedSet.class, NavigableSet.class,
                Queue.class, Deque.class, BlockingQueue.class, BlockingDeque.class, Map.class, SortedMap.class, NavigableMap.class, ConcurrentMap.class,
                ConcurrentNavigableMap.class);

        // Prefer insertion order. LinkedList allows null queue elements and retains both
        // List and Deque for reversed linked lists. JSON cannot preserve custom comparators.
        private static final List<Class<?>> STAND_INS = List.of(ArrayList.class, LinkedHashSet.class, TreeSet.class, LinkedList.class,
                LinkedBlockingQueue.class, LinkedBlockingDeque.class, LinkedTransferQueue.class, LinkedHashMap.class, TreeMap.class, ConcurrentHashMap.class,
                ConcurrentSkipListMap.class);

        @Override
        protected Class<?> computeValue(final Class<?> type) {
            if (type.isArray()) {
                // Even if the array itself is constructible, its elements may not be (e.g. EnumSet[]).
                final Class<?> component = type.getComponentType();
                final Class<?> target = get(component);
                return target == component ? type : target.arrayType();
            }

            if (!isJdkContainer(type) || (type.isInterface() ? READABLE_INTERFACES.contains(type) : canInstantiate(type))) {
                return type;
            }

            // Matching only interfaces would read AbstractSequentialList[] as ArrayList[]
            // and AbstractQueue[] as LinkedList[]. Neither can be cast to the declared array.
            for (final Class<?> candidate : STAND_INS) {
                if (type.isAssignableFrom(candidate)) {
                    return candidate;
                }
            }

            // A bare Collection or Map can lose a more specific contract. Find a concrete
            // type implementing every public JDK container interface, including inherited ones.
            final Set<Class<?>> required = new HashSet<>();
            final Deque<Class<?>> pending = new ArrayDeque<>();
            pending.add(type);
            while (!pending.isEmpty()) {
                final Class<?> current = pending.removeFirst();
                if (current.isInterface() && Modifier.isPublic(current.getModifiers()) && isJdkContainer(current) && !required.add(current)) {
                    continue; // Shared ancestor already visited via another interface.
                }
                if (current.getSuperclass() != null) {
                    pending.add(current.getSuperclass());
                }
                Collections.addAll(pending, current.getInterfaces());
            }

            for (final Class<?> candidate : STAND_INS) {
                if (required.stream().allMatch(contract -> contract.isAssignableFrom(candidate))) {
                    return candidate;
                }
            }
            return type; // Leave an unfamiliar JDK contract to the parser instead of silently changing it.
        }

        private static boolean isJdkContainer(final Class<?> type) {
            return type.getPackageName().startsWith("java.util") && (Collection.class.isAssignableFrom(type) || Map.class.isAssignableFrom(type));
        }

        private static boolean canInstantiate(final Class<?> type) {
            if (!Modifier.isPublic(type.getModifiers()) || type.getEnclosingClass() != null || Modifier.isAbstract(type.getModifiers())) {
                return false;
            }
            try {
                type.getConstructor();
                return true;
            } catch (final NoSuchMethodException | SecurityException e) {
                return false;
            }
        }
    }

    /** Size of each memory segment in bytes (1 MB). */
    static final int SEGMENT_SIZE = 1024 * 1024;

    /** Minimum slot size in bytes. All slot sizes are rounded up to a multiple of this value. */
    static final int MIN_BLOCK_SIZE = 64;

    /** Default maximum size for a single memory block (8 KB). */
    static final int DEFAULT_MAX_BLOCK_SIZE = 8192;

    /**
     * Bits used for the slot index inside a packed slot handle. A segment holds at most
     * {@code SEGMENT_SIZE / MIN_BLOCK_SIZE} = 16384 = 2^14 slots, so 14 bits always suffice.
     */
    private static final int SLOT_INDEX_BITS = 14;
    private static final int SLOT_INDEX_MASK = (1 << SLOT_INDEX_BITS) - 1;

    /** Suppresses a fresh vacate pass for this long after the previous one finished. */
    private static final long VACATE_DEBOUNCE_NANOS = TimeUnit.MILLISECONDS.toNanos(3000);

    /** {@code storeSelector} results: memory first with disk fallback, memory only, disk only. */
    private static final int STORE_DEFAULT = 0;
    private static final int STORE_MEMORY_ONLY = 1;
    private static final int STORE_DISK_ONLY = 2;

    /**
     * Number of keys with orphaned store bytes at which the first high-water warning is logged. Each
     * cache's warning mark starts here, doubles after every warning, and restarts here only once a
     * {@code clear()} has removed all of them.
     */
    static final int ORPHANED_STORE_KEYS_WARN_THRESHOLD = 1024;

    /**
     * Shared scheduled executor used for the periodic maintenance task of all off-heap cache
     * instances created from this class. Workers use the shared cache thread group and normal
     * priority and do not inherit a cache creator's request context.
     */
    static final ScheduledExecutorService SCHEDULED_EXECUTOR = createMaintenanceExecutor();

    /**
     * Creates the shared maintenance scheduler: daemon threads plus a delayed-shutdown JVM exit hook.
     * If this class is first loaded during JVM shutdown, registering that hook throws
     * {@link IllegalStateException}; the scheduler then still uses daemon threads, just without the
     * hook, so class initialization succeeds (as {@link AbstractCache}'s executor does) and building a
     * cache fails with the documented {@link IllegalStateException} from its own hook registration
     * instead of an {@link ExceptionInInitializerError}.
     *
     * @return the scheduler that runs every off-heap cache's periodic maintenance
     */
    static ScheduledExecutorService createMaintenanceExecutor() {
        final ScheduledThreadPoolExecutor executor = createMaintenancePool(IOUtil.CPU_CORES);
        registerShutdownHook(executor, "abacus-offheap-maintenance-shutdown");
        return Executors.unconfigurableScheduledExecutorService(executor);
    }

    static ScheduledThreadPoolExecutor createMaintenancePool(final int workers) {
        final ThreadFactory factory = cacheThread().daemon().name("abacus-offheap-maintenance-", 0).factory();
        final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(workers, factory) {
            @Override
            protected void afterExecute(final Runnable task, final Throwable failure) {
                resetWorkerContext();
            }
        };
        // Without this, a cancelled maintenance task sits in the executor's queue until its next
        // scheduled run, holding a strong reference to the closed cache and preventing GC.
        executor.setRemoveOnCancelPolicy(true);

        return executor;
    }

    /** Why an entry is being freed; determines eviction counting. */
    enum FreeCause {
        /** Superseded by a new same-key entry; never counted as an eviction. */
        REPLACED,
        /**
         * Explicit remove()/clear()/close(), a disk entry whose bytes a failed same-key put
         * overwrote, or a put's or promotion's entry the map failed to link.
         */
        REMOVED,
        /** The store already confirmed the bytes are absent. Only the in-memory index needs cleanup. */
        STORE_MISS,
        /** TTL/idle expiry (lazy on access, or the maintenance sweep). Counted as an eviction. */
        EXPIRED,
        /** Reclaimed by the memory-pressure vacate pass. Counted as an eviction. */
        EVICTED
    }

    // ------------------------------------------------------------------------------------- state

    /** The concrete subclass logger, used for all cache log output. */
    final Logger logger;

    /** Total size of the native off-heap region in bytes ({@code capacityInMB * 1048576}). */
    final long capacityInBytes;
    /** Total number of 1 MB segments in the native region (immutable after construction). */
    private final int segmentCount;
    /** Base address of the native region returned by {@link #allocate(long)}. */
    final long baseAddress;
    /** Maximum size of a single memory block in bytes, rounded up to a multiple of {@link #MIN_BLOCK_SIZE}. */
    final int maxBlockSize;

    /**
     * Same-key mutations use the map's atomic per-key compute. Only close() replaces the map.
     * The volatile reference also publishes that change to heap-only probes outside the lifecycle lock.
     */
    private volatile ConcurrentHashMap<K, Entry<V>> entries = new ConcurrentHashMap<>();

    private final Object orphanedStoreKeysLock = new Object();
    /**
     * Keys whose store bytes could not be removed when an entry was retired or a disk put failed.
     * Identity avoids calling a key's potentially failing hashCode or equals during cleanup.
     * Unbounded because the store has no API for enumerating lost keys. The set and its counters
     * are guarded by {@link #orphanedStoreKeysLock}, which remains stable when the set is replaced.
     */
    private Set<K> orphanedStoreKeys = Collections.newSetFromMap(new IdentityHashMap<>(1));
    /** Size of {@link #orphanedStoreKeys} at which the next high-water warning is logged. */
    private int orphanedStoreKeysWarnAt = ORPHANED_STORE_KEYS_WARN_THRESHOLD;
    /**
     * Count batches, as a retry may drop keys reclaimed by newer disk entries. Concurrent
     * clear() calls share the lifecycle read lock and must not mistake a drained set for full recovery.
     */
    private int orphanRetriesInProgress;

    /**
     * Close() takes the write side while operations touching native memory or the store hold the
     * read side, so neither resource is released underneath an in-flight operation. Heap-only
     * probes do not acquire this lock.
     */
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();

    private static final String KRYO_FALLBACK_WARNING = "Kryo could not initialize";

    // Only operations with diagnostics create a batch. A serializer or store callback can reenter
    // this cache, so the outermost call on this thread owns delivery after unlocking.
    private final ThreadLocal<Map<String, CleanupWarning>> cleanupWarnings = new ThreadLocal<>();
    // Skip even ThreadLocal.get() on the normal path. It creates a map on a fresh thread.
    private final AtomicInteger pendingWarningBatches = new AtomicInteger();

    private volatile boolean closed;

    // --- allocator (all fields below are guarded by allocatorLock) ------------------------------

    /** The single allocator mutex: segment dedication, slot allocation/release, and reclamation. */
    private final Object allocatorLock = new Object();
    /**
     * Marks which segments are currently dedicated to a slot-size class. Pre-sized to the segment
     * count so {@code set} never grows its backing array (no allocation, hence no
     * {@link OutOfMemoryError}, while allocator state is being updated).
     */
    private final BitSet dedicatedSegments;
    /** Maintained with the bitmap so multi-slot allocation never scans it just to count free segments. */
    private int dedicatedSegmentCount;
    private static final Segment[] NO_SEGMENTS = new Segment[0];
    private Segment[] segments;
    /**
     * Per size class, the head and tail of its vacancy list: only the dedicated segments with free
     * slots, linked through {@link Segment#prev}/{@link Segment#next}; full segments are unlinked and
     * stay indexed by dedicatedSegments. The list is intrusive so that linking and unlinking never
     * allocate, and so can never fail half-way: an {@code ArrayDeque}, for one, stores an added
     * element BEFORE growing its array, so an OutOfMemoryError from that growth leaves it reading as
     * empty to {@code isEmpty()} and its iterator while {@code peekFirst()} still returns the
     * element, which would make a still-full segment the class's allocation head.
     */
    private Segment[] vacancyHeads;
    private Segment[] vacancyTails;
    /** Lower bound for the next free-segment scan. */
    private int nextFreeSegmentHint = 0;
    /** Number of dedicated segments with no occupied slot; lets reclamation skip a futile scan. */
    private int emptyDedicatedSegmentCount = 0;
    /**
     * Marks size-class indices that have at least one empty segment awaiting reclamation. Pre-sized
     * to the class count for the same reason as {@link #dedicatedSegments}: a growth failure after
     * {@code emptyDedicatedSegmentCount} was incremented would hide that empty segment from every
     * later reclamation.
     */
    private final BitSet classesWithEmptySegments;

    // --- statistics ------------------------------------------------------------------------

    // LongAdder (rather than AtomicLong) for write-heavy monotonic counters outside install/free.
    private final LongAdder hitCount = new LongAdder();
    private final LongAdder missCount = new LongAdder();
    private final LongAdder putCount = new LongAdder();
    // Named after the OffHeapCacheStats components they populate.
    private final LongAdder putCountToDisk = new LongAdder();
    private final LongAdder hitCountFromDisk = new LongAdder();

    // Orthogonal AtomicLong gauges maintained by install/free (never allocate cells, so they
    // cannot throw OutOfMemoryError mid-retirement, cannot mask slot-release failures, and keep
    // memory vs. disk counts strictly separate so concurrent disk activity never skews vacate).
    private final AtomicLong evictionCount = new AtomicLong();
    private final AtomicLong evictionCountFromDisk = new AtomicLong();
    private final AtomicLong totalOccupiedMemorySize = new AtomicLong();
    private final AtomicLong dataSizeInMemory = new AtomicLong();
    private final AtomicLong dataSizeOnDisk = new AtomicLong();
    /**
     * Live memory-resident entries, maintained by install/free; read by size(), stats(), and
     * evictLeastRecentlyAccessed() instead of entries.size(). ConcurrentHashMap updates its own
     * count only after a compute has linked the node and reorganized its bin, so a failure there
     * (e.g. a key whose compareTo throws while an overlong bin is treeified) leaves that count
     * permanently off by the linked entry.
     */
    private final AtomicLong sizeInMemory = new AtomicLong();
    /** Live disk-backed entries, maintained by install/free. */
    private final AtomicLong sizeOnDisk = new AtomicLong();

    private final TimingStats writeToDiskTimes = new TimingStats();
    private final TimingStats readFromDiskTimes = new TimingStats();

    // --- vacate ----------------------------------------------------------------------------

    /** Single-flight gate: at most one asynchronous vacate pass runs at a time. */
    private final AtomicBoolean vacating = new AtomicBoolean();
    /** Initialized one debounce interval in the past so the first pass is never suppressed. */
    private volatile long lastVacateFinishedNanos = System.nanoTime() - VACATE_DEBOUNCE_NANOS;

    // --- configuration -----------------------------------------------------------------------

    /** Fraction of entries evicted by a memory-pressure vacate pass; a configured {@code 0} is replaced with the default. */
    final float vacatingFactor;
    /** Whether disk I/O timing statistics are recorded. */
    final boolean statsTimeOnDisk;

    // These objects can retain application data. All uses after construction hold the
    // lifecycle lock, so close can detach them under its exclusive hold after the last store call.
    private final boolean usesJsonWriter;
    private final boolean usesJsonReader;
    /** Serializer for non-raw values; defaults to Kryo (if available) or JSON when none is configured. */
    BiConsumer<? super V, ByteArrayOutputStream> serializer;
    /** Deserializer for non-raw values; defaults to Kryo (if available) or JSON when none is configured. */
    BiFunction<byte[], Type<V>, ? extends V> deserializer;
    /** Disk spill-over store, or {@code null} for a memory-only cache; owned and closed by this cache. */
    OffHeapStore<K> offHeapStore;
    /** Optional predicate deciding when a disk read is promoted back into memory; {@code null} disables promotion. */
    TriPredicate<ActivityPrint, Integer, Long> testerForLoadingItemFromDiskToMemory;
    /** Optional per-put routing function returning 0 (memory, disk fallback), 1 (memory only), or 2 (disk only). */
    TriFunction<? super K, ? super V, Integer, Integer> storeSelector;

    /** Store reads are timed for the timing statistics AND for the promotion tester's read-time argument. */
    private final boolean measureStoreReadTime;
    /** A custom decoder can modify its input. Built-in readers leave the bytes intact for promotion. */
    private final boolean protectPromotionBytes;
    /**
     * Latched to {@code true} once any entry with a finite TTL or idle timeout is put (or when a
     * promotion predicate is configured). Lets periodic and vacate sweeps skip traversing the map
     * when no entry can expire.
     */
    private volatile boolean hasExpiringEntries;

    private volatile ScheduledFuture<?> maintenanceFuture;
    private volatile Thread shutdownHook;

    // ------------------------------------------------------------------------------ construction

    /**
     * Constructs an {@code AbstractOffHeapCache} with the specified configuration: allocates the
     * native region, prepares the segment allocator, schedules the periodic maintenance pass
     * (expiry sweep + empty-segment reclamation) when {@code evictDelay > 0}, and registers a JVM
     * shutdown hook that closes the cache. If any initialization step after the native allocation
     * fails, everything acquired so far (native memory, shutdown hook, scheduled task, the supplied
     * store) is released before the failure propagates.
     *
     * @param capacityInMB the total off-heap capacity in megabytes; must be positive
     * @param maxBlockSize the maximum single-slot size in bytes, in {@code [1024, SEGMENT_SIZE]};
     *                     rounded up to a multiple of {@code MIN_BLOCK_SIZE}
     * @param evictDelay the delay in milliseconds between maintenance passes; {@code 0} or a
     *                   negative value disables the periodic pass (lazy expiry still applies)
     * @param defaultLiveTime the default TTL in milliseconds for entries added without an explicit
     *                        one; {@code <= 0} means no expiration
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries added
     *                           without an explicit one; {@code <= 0} means no idle limit
     * @param vacatingFactor the fraction of entries evicted by a memory-pressure vacate pass, in
     *                       {@code [0.0, 1.0]}; {@code 0} selects the default (0.2)
     * @param serializer custom serializer, or {@code null} for the default (Kryo/JSON)
     * @param deserializer custom deserializer, or {@code null} for the default
     * @param offHeapStore optional disk store for spill-over; {@code null} for memory-only. The
     *                     cache owns it and closes it in {@link #close()}
     * @param statsTimeOnDisk whether to record disk I/O timing statistics
     * @param testerForLoadingItemFromDiskToMemory optional predicate deciding when a disk read is
     *                                             promoted back into memory; receives the entry's
     *                                             live {@link ActivityPrint}, its serialized size,
     *                                             and the store-read time in milliseconds; never
     *                                             consulted for values routed disk-only or values
     *                                             too large to fit in the native region
     * @param storeSelector optional per-put routing function returning 0 (memory, disk fallback),
     *                      1 (memory only), or 2 (disk only); a disk-only value is never promoted
     *                      into memory afterwards
     * @param logger the concrete subclass logger
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive, if {@code maxBlockSize}
     *                                  is outside {@code [1024, SEGMENT_SIZE]}, if {@code vacatingFactor}
     *                                  is outside {@code [0.0, 1.0]} (or is NaN), or if {@code logger}
     *                                  is {@code null}
     * @throws OutOfMemoryError if the Java heap cannot hold the per-segment table (allocated
     *                          before any native memory is requested; possible for a very large
     *                          {@code capacityInMB}), or if the native allocation cannot be reserved
     * @throws IllegalStateException if the JVM is already shutting down when the shutdown hook is
     *                               registered (all cache-owned resources are released before this
     *                               propagates)
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance
     *                                    scheduler rejects its task (all cache-owned resources are
     *                                    released before this propagates)
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    protected AbstractOffHeapCache(final int capacityInMB, final int maxBlockSize, final long evictDelay, final long defaultLiveTime,
            final long defaultMaxIdleTime, final float vacatingFactor, final BiConsumer<? super V, ByteArrayOutputStream> serializer,
            final BiFunction<byte[], Type<V>, ? extends V> deserializer, final OffHeapStore<K> offHeapStore, final boolean statsTimeOnDisk,
            final TriPredicate<ActivityPrint, Integer, Long> testerForLoadingItemFromDiskToMemory,
            final TriFunction<? super K, ? super V, Integer, Integer> storeSelector, final Logger logger)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        super(defaultLiveTime, defaultMaxIdleTime);

        N.checkArgPositive(capacityInMB, cs.capacityInMB);
        N.checkArgument(maxBlockSize >= 1024 && maxBlockSize <= SEGMENT_SIZE, "maxBlockSize must be in the range [1024, {}]: {}", SEGMENT_SIZE, maxBlockSize);
        N.checkArgument(vacatingFactor >= 0f && vacatingFactor <= 1f, "vacatingFactor must be in the range [0.0, 1.0]: {}", vacatingFactor);

        this.logger = N.checkArgNotNull(logger, cs.logger);
        segmentCount = capacityInMB;
        capacityInBytes = capacityInMB * (1024L * 1024L);
        this.maxBlockSize = roundUpToMinBlock(maxBlockSize);
        this.vacatingFactor = vacatingFactor == 0f ? DEFAULT_VACATING_FACTOR : vacatingFactor;
        // Only paired defaults can use cache-specific encodings. Static method references
        // defer PlainCodec initialization until an operation actually invokes that callback.
        usesJsonWriter = !KRYO_AVAILABLE && serializer == null;
        usesJsonReader = !KRYO_AVAILABLE && deserializer == null;
        if ((serializer == null) != (deserializer == null)) {
            this.serializer = serializer == null ? PlainCodec::serialize : serializer;
            this.deserializer = deserializer == null ? PlainCodec::deserialize : deserializer;
        } else {
            this.serializer = serializer == null ? SERIALIZER : serializer;
            this.deserializer = deserializer == null ? (BiFunction) DESERIALIZER : deserializer;
        }
        this.offHeapStore = offHeapStore;
        this.statsTimeOnDisk = statsTimeOnDisk;
        this.testerForLoadingItemFromDiskToMemory = testerForLoadingItemFromDiskToMemory;
        this.storeSelector = storeSelector;
        measureStoreReadTime = statsTimeOnDisk || testerForLoadingItemFromDiskToMemory != null;
        protectPromotionBytes = deserializer != null && testerForLoadingItemFromDiskToMemory != null;
        // Conservatively enable expiry sweeps whenever a promotion callback receives ActivityPrint.
        hasExpiringEntries = testerForLoadingItemFromDiskToMemory != null;

        // Segments are created lazily on first dedication so large caches do not allocate
        // capacityInMB Segment + BitSet objects upfront.
        segments = new Segment[segmentCount];
        dedicatedSegments = new BitSet(segmentCount);

        // One head and one tail reference per possible size class (up to 16384 per cache).
        vacancyHeads = new Segment[this.maxBlockSize / MIN_BLOCK_SIZE];
        vacancyTails = new Segment[vacancyHeads.length];
        classesWithEmptySegments = new BitSet(vacancyHeads.length);

        baseAddress = allocate(capacityInBytes);

        // From this point on a failing initialization step would leak the native allocation
        // (close() is not reachable for a half-constructed instance), so release everything
        // acquired so far before propagating.
        try {
            // Register the shutdown hook before scheduling periodic maintenance so that a
            // JVM-shutdown rejection never leaves a live maintenance task racing with cleanup.
            // The JVM retains each hook for the cache's lifetime; do not capture the creating
            // thread's inherited thread-locals.
            final Thread hook = cacheThread().name("abacus-offheap-cache-shutdown").unstarted(() -> {
                try {
                    logger.info("Closing off-heap cache on JVM shutdown");
                } finally {
                    close();
                }
            });

            // Assign shutdownHook before registration so if JVM shutdown immediately fires hook -> close(),
            // removeShutdownHook() sees it cleanly; cleared if addShutdownHook throws.
            shutdownHook = hook;
            try {
                Runtime.getRuntime().addShutdownHook(hook);
            } catch (final Throwable t) {
                shutdownHook = null;
                throw t;
            }

            if (evictDelay > 0) {
                final ScheduledFuture<?> future = SCHEDULED_EXECUTOR.scheduleWithFixedDelay(this::runMaintenance, evictDelay, evictDelay,
                        TimeUnit.MILLISECONDS);
                // Publish under lifecycleLock so a racing JVM shutdown hook calling close() cannot miss cancelling it.
                lifecycleLock.writeLock().lock();
                try {
                    if (closed) {
                        // Holding lifecycleLock.writeLock() with closed == true guarantees no pass
                        // can enter the cache; match cancelMaintenance() by not interrupting the
                        // shared scheduler worker if it is already exiting or logging.
                        future.cancel(false);
                    } else {
                        maintenanceFuture = future;
                    }
                } finally {
                    lifecycleLock.writeLock().unlock();
                }
            }
        } catch (final Throwable initFailure) {
            // Even an undeclared checked failure must release the native allocation before it escapes.
            // Acquire the exclusive lifecycle lock and check !closed so a racing shutdown hook that
            // already ran close() does not cause double deallocate() or double offHeapStore.close().
            lifecycleLock.writeLock().lock();
            try {
                if (!closed) {
                    closed = true;
                    CacheCleanup.collect(initFailure, this::cancelMaintenance);
                    CacheCleanup.collect(initFailure, this::removeShutdownHook);
                    CacheCleanup.collect(initFailure, this::deallocate);
                    CacheCleanup.collect(initFailure, this::closeStoreAndReleaseCallbacks);
                }
            } finally {
                lifecycleLock.writeLock().unlock();
            }

            throw initFailure;
        }
    }

    /** Periodic maintenance: removes expired entries and reclaims empty segments. */
    private void runMaintenance() {
        runBackgroundPass(false);
    }

    private void runBackgroundPass(final boolean underPressure) {
        // Keep close() from deallocating while this pass is traversing cache structures.
        Throwable failure = null;
        try {
            lifecycleLock.readLock().lock();
            try {
                if (!closed) {
                    try {
                        if (underPressure) {
                            // Expired memory entries count toward the eviction target. Leave
                            // expired disk entries for maintenance because they free no native memory.
                            evictLeastRecentlyAccessed(sweepExpiredEntries(true));
                        } else {
                            sweepExpiredEntries(false);
                        }
                    } catch (final Throwable e) {
                        failure = e;
                    }
                    // Still reclaim any segments emptied before a sweep/eviction failure (e.g. OOM
                    // building eviction candidate arrays); reclamation is allocation-free.
                    try {
                        reclaimEmptySegments();
                    } catch (final Throwable e) {
                        failure = mergeFailure(failure, e);
                    }
                }
            } finally {
                lifecycleLock.readLock().unlock();
            }
        } catch (final Throwable e) {
            // A throwable escaping scheduled maintenance suppresses all subsequent runs.
            failure = e;
        }

        try {
            reportCleanupWarnings(failure, WarningContext.BACKGROUND);
        } catch (final Throwable ignored) {
            // Even attaching a logger error to the pass failure can exhaust memory.
            // Keep the scheduler alive and still report the original failure below.
        }
        if (failure != null) {
            warnBackgroundFailure(underPressure ? "Off-heap cache vacate pass failed; a later put under memory pressure will retry"
                    : "Off-heap cache maintenance pass failed; will retry on the next scheduled run", failure);
        }
    }

    private void warnBackgroundFailure(final String message, final Throwable failure) {
        try {
            if (lifecycleLock.getReadHoldCount() != 0) {
                deferWarning(message, failure);
            } else {
                logger.warn(message, failure);
            }
        } catch (final Throwable ignored) {
            // An exception from a logging backend must not cancel periodic maintenance
            // or prevent a pressure pass from reclaiming the remaining slots.
        }
    }

    // ------------------------------------------------------------------------- subclass hooks

    /**
     * Allocates the specified amount of off-heap memory. Called exactly once, during construction.
     *
     * @param capacityInBytes the number of bytes to allocate; always positive and a multiple of
     *                        {@code SEGMENT_SIZE}
     * @return the base address of the allocated region, used for all subsequent memory access
     * @throws IllegalArgumentException if {@code capacityInBytes} is negative (both built-in
     *         backends reject a negative size this way; unreachable through normal construction
     *         because {@code capacityInMB} is validated to be positive first)
     * @throws IllegalStateException if a built-in backend has already allocated its memory region
     * @throws OutOfMemoryError if the implementation cannot reserve the requested amount of native memory
     */
    protected abstract long allocate(long capacityInBytes) throws IllegalArgumentException, IllegalStateException, OutOfMemoryError;

    /**
     * Releases the off-heap memory reserved by {@link #allocate(long)}. Called at most once, from
     * the lifecycle-write-locked {@link #close()} or from the constructor's failure-cleanup path
     * before the instance is published, so implementations need not be thread-safe.
     *
     * @throws RuntimeException if the native-memory backend fails to release its allocation
     */
    protected abstract void deallocate() throws RuntimeException;

    /**
     * Copies bytes from a heap array into off-heap memory. May be called concurrently for
     * different (disjoint) destination regions.
     *
     * @param startPtr the destination address in off-heap memory
     * @param bytes the source array; must not be {@code null}, including for a zero-length copy
     * @param srcOffset the zero-based source-array index. A backend that needs an object-layout
     *                  base offset must add it using {@code long} arithmetic in this hook.
     * @param len the number of bytes to copy
     * @throws IllegalArgumentException if {@code bytes} is {@code null}
     * @throws RuntimeException if the backend rejects the source array, address, offset, or length,
     *         or if its native-memory region is no longer accessible
     */
    protected abstract void copyToMemory(long startPtr, byte[] bytes, int srcOffset, int len) throws IllegalArgumentException, RuntimeException;

    /**
     * Copies bytes from off-heap memory into a heap array. May be called concurrently for
     * different source regions.
     *
     * @param startPtr the source address in off-heap memory
     * @param bytes the destination array; must not be {@code null}, including for a zero-length copy
     * @param destOffset the zero-based destination-array index
     * @param len the number of bytes to copy
     * @throws IllegalArgumentException if {@code bytes} is {@code null}
     * @throws RuntimeException if the backend rejects the destination array, address, offset, or length,
     *         or if its native-memory region is no longer accessible
     */
    protected abstract void copyFromMemory(long startPtr, byte[] bytes, int destOffset, int len) throws IllegalArgumentException, RuntimeException;

    // ------------------------------------------------------------------------------------- get

    /**
     * Retrieves the value associated with the specified key, or {@code null} if no live mapping
     * exists. An expired entry encountered here is removed (and counted as an eviction). For a
     * disk-backed entry, the serialized bytes are fetched from the {@link OffHeapStore} and the
     * entry may be promoted back into memory when the configured promotion predicate accepts it,
     * unless the {@code storeSelector} routed it disk-only when it was put or it is too large to fit
     * in the native region (such an entry always stays on disk). Fetching live bytes refreshes the idle timer even if deserialization subsequently
     * fails. Promotion preserves that access time and the original TTL deadline. A read that found live bytes can
     * still return its value if the entry expires while deserialization or promotion is running.
     * A read that races a same-key put or a promotion returns the value it finds before or after
     * the replacement when the key remains live and its backing bytes are available throughout.
     * An unchecked exception thrown by the {@link OffHeapStore} read (its contract for an
     * operational read failure), by value deserialization, by the promotion predicate, or by the
     * promotion's native-memory copy is propagated. A failed promotion leaves the disk-backed
     * entry in place. If the logger throws an {@link Error} while reporting a store cleanup
     * failure after promotion, the promoted value remains in memory.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]>builder().capacityInMB(64).build();
     * cache.put("k", new byte[] { 1, 2, 3 });   // returns true
     *
     * byte[] value = cache.getOrNull("k");      // returns a new array {1, 2, 3}; resets the idle timer
     * value[0] = 9;                             // does not affect the cached copy
     * cache.getOrNull("absent");                // returns null
     * cache.getOrNull(null);                    // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the key whose associated value is to be returned; must not be {@code null}
     * @return the cached value, or {@code null} if the key is not present (including when it is
     *         removed concurrently), the entry has expired, or the disk-backed entry's bytes are
     *         missing from the store
     * @throws IllegalStateException if the cache has been closed, or if a value cannot be
     *                               reconstructed because the fetched size no longer matches the
     *                               recorded size (data corruption), or because a configured
     *                               deserializer returned {@code null}
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws RuntimeException if the backing-store read, value deserialization, promotion predicate,
     *         or native-memory copy throws an unchecked exception
     */
    @MayReturnNull
    @Override
    public V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        Throwable failure = null;
        lifecycleLock.readLock().lock();
        try {
            assertNotClosed();

            N.checkArgNotNull(key, cs.key);

            Entry<V> entry = entries.get(key);

            // Outcome flags resolved under the entry's shared read hold; map updates that acquire
            // a map bin lock are deferred until after the hold is released (lock order: bin ->
            // entry write hold, never the reverse).
            FreeCause missCause = null;
            byte[] bytes = null;
            long storeReadMillis = -1L;

            for (;;) {
                if (entry == null) {
                    missCount.increment();
                    return null;
                }

                if (!entry.tryBeginRead()) {
                    // Retired between the map lookup and the read hold by a same-key put, promotion,
                    // or removal: read whatever now maps the key, so a key that stays mapped never reads as a miss.
                    entry = successorOf(key, entry);
                    continue;
                }

                try {
                    if (entry.isExpired()) {
                        missCause = FreeCause.EXPIRED;
                    } else if (entry.isMemory()) {
                        bytes = new byte[entry.size];
                        copyEntryFromMemory(entry, bytes);
                        entry.touch();
                    } else {
                        // The store fetch runs under the entry's shared read hold: multiple concurrent
                        // readers proceed in parallel while every path that overwrites or removes this
                        // entry's bytes takes the exclusive write hold first, so bytes read here are
                        // guaranteed to be this entry's own.
                        final long startedAt = measureStoreReadTime ? System.nanoTime() : 0L;
                        final byte[] storeBytes = offHeapStore.get(key);

                        if (measureStoreReadTime) {
                            storeReadMillis = elapsedMillisSince(startedAt);
                        }

                        if (storeBytes == null) {
                            missCause = FreeCause.STORE_MISS;
                        } else if (storeBytes.length != entry.size) {
                            // Cannot be an internal race (see the ordering argument above); the store
                            // itself returned bytes inconsistent with what was written.
                            throw new IllegalStateException("Failed to retrieve value: fetched size (" + storeBytes.length
                                    + " bytes) does not match expected size (" + entry.size + " bytes)");
                        } else {
                            // The OffHeapStore contract permits get() to return its own retained
                            // array; never expose it to the caller or a custom deserializer.
                            bytes = storeBytes.clone();
                            entry.touch();
                        }
                    }
                } finally {
                    entry.endRead();
                }

                if (missCause != null) {
                    if (statsTimeOnDisk && storeReadMillis >= 0) {
                        readFromDiskTimes.record(storeReadMillis);
                        storeReadMillis = -1L;
                    }
                    final Entry<V> refreshed = removeIfCurrent(key, entry, missCause);
                    if (refreshed != null) {
                        // A concurrent read refreshed this entry or a concurrent write replaced it.
                        entry = refreshed;
                        missCause = null;
                        continue;
                    }
                    missCount.increment();
                    return null;
                }

                break;
            }

            if (statsTimeOnDisk && storeReadMillis >= 0) {
                readFromDiskTimes.record(storeReadMillis);
            }

            final boolean readFromDisk = !entry.isMemory();
            // A custom deserializer is allowed to decode in place. Preserve the pristine store
            // bytes only when a custom deserializer runs AND this read may subsequently promote
            // the entry to memory. The built-in decoder leaves the input bytes unchanged,
            // raw byte[]/ByteBuffer values skip deserializers, and disk-only
            // and oversized entries can never be promoted.
            final byte[] bytesToDeserialize = readFromDisk && protectPromotionBytes && !entry.diskOnly && !isRawValueType(entry.type)
                    && canEverFitInMemory(entry.size) ? bytes.clone() : bytes;
            final V value = deserializeValue(bytesToDeserialize, entry.type);

            // Count hits only once the value has been successfully reconstructed so a throwing or
            // null-returning deserializer is never classified as a hit (matching hitCountFromDisk).
            hitCount.increment();

            if (readFromDisk) {
                hitCountFromDisk.increment();
                maybePromoteToMemory(key, entry, bytes, storeReadMillis);
            }

            return value;
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            finishOperation(failure);
        }
    }

    /**
     * Promotes a just-read disk entry back into memory when the configured predicate accepts it.
     * Best-effort: if no memory can be allocated or the mapping changed concurrently, the disk
     * entry simply stays in place. Promotion preserves the original creation/access timestamps,
     * expiration limits, and access count; copying the value must not restart either clock.
     *
     * @throws RuntimeException if the promotion predicate or native-memory copy throws an unchecked exception
     */
    private void maybePromoteToMemory(final K key, final Entry<V> diskEntry, final byte[] bytes, final long storeReadMillis) throws RuntimeException {
        // A value the storeSelector routed disk-only, or one that can never fit in the native
        // region, must stay on disk: skip consulting the promotion predicate for doomed promotions.
        if (testerForLoadingItemFromDiskToMemory == null || diskEntry.diskOnly || diskEntry.freed || !canEverFitInMemory(diskEntry.size)
                || !testerForLoadingItemFromDiskToMemory.test(diskEntry.activityPrint, diskEntry.size, Math.max(0L, storeReadMillis))) {
            return;
        }

        // Single-flight per disk entry: prevent concurrent readers of a hot disk key from each
        // allocating and copying duplicate off-heap slots only to discard all but one.
        if (diskEntry.isExpired() || !diskEntry.tryStartPromotion()) {
            return;
        }

        try {
            // A reader delayed (e.g. in the promotion predicate) after another reader finished
            // promoting this entry can still win the flag, which that promotion has already
            // released. It frees the disk entry before releasing the flag, so re-checking here skips
            // a second, doomed slot allocation and native copy.
            if (diskEntry.freed) {
                return;
            }

            final int size = diskEntry.size;
            final boolean singleSlot = size <= maxBlockSize;
            // Allocated before any slot is reserved: an OutOfMemoryError between the reservation and
            // the cleanup block below would otherwise strand the slots until close().
            final PutState<V> state = new PutState<>();
            final long firstSlot;
            final long[] extraSlots;

            if (singleSlot) {
                firstSlot = allocateSingleSlot(slotSizeOfSingle(size));
                if (firstSlot < 0) {
                    return; // No memory available; promotion is an optimization only.
                }
                extraSlots = null;
            } else {
                extraSlots = allocateSlots(size);
                if (extraSlots == null) {
                    return; // No memory available; promotion is an optimization only.
                }
                firstSlot = extraSlots[0];
            }

            try {
                if (singleSlot) {
                    copyToMemory(chunkAddress(firstSlot, size), bytes, 0, size);
                } else {
                    copyMultiSlotBytes(size, extraSlots, bytes, 0, true);
                }

                entries.compute(key, (k, current) -> {
                    if (current != diskEntry) {
                        // The mapping changed concurrently; keep it and discard the copy after compute.
                        return current;
                    }

                    synchronized (diskEntry) {
                        diskEntry.lockWrite();
                        try {
                            // Allocation, copying, or waiting for this key can outlast either deadline.
                            // Recheck after prior readers finish, before installing the value.
                            if (diskEntry.freed || diskEntry.isExpired()) {
                                return current;
                            }

                            // Transfer the live activity record under the disk entry's exclusive write hold.
                            // Only the new mapping can update it after publication. Its identity lets clear()
                            // follow a promotion while still distinguishing a concurrent replacement put.
                            final Entry<V> memoryEntry = new Entry<>(diskEntry.type, size, diskEntry.activityPrint, firstSlot, extraSlots);
                            installReplacement(k, diskEntry, memoryEntry, state);
                            return memoryEntry;
                        } finally {
                            diskEntry.unlockWrite();
                        }
                    }
                });
            } catch (final Throwable e) {
                finishCleanupAfterFailure(state, e);
                // Copy failures and a throwing key hashCode/equals must release unpublished slots.
                // Throwable rather than RuntimeException | Error so an undeclared checked exception
                // (Kotlin, sneaky throws) cannot strand the slots until close(); still rethrown.
                if (state.installed == null) {
                    CacheCleanup.collect(e, () -> discardUninstalledSlots(firstSlot, extraSlots));
                } else {
                    // Installed, then the compute failed (the disk entry's retirement, or the map
                    // after the function returned): free the entry, its slots and counters, unless
                    // the map linked it.
                    CacheCleanup.collect(e, () -> discardIfUnlinked(key, state.installed));
                }
                throw e;
            }

            if (state.installed == null) {
                // Keep rejection cleanup outside the catch above: a failure while reclaiming an
                // already-released segment must never cause its slot handles to be released twice.
                discardUninstalledSlots(firstSlot, extraSlots);
            } else {
                finishCleanup(state);
            }
        } finally {
            diskEntry.finishPromotion();
        }
    }

    // ------------------------------------------------------------------------------------- put

    /**
     * Stores a key-value pair with the specified expiration settings. The value is serialized and
     * placed in off-heap memory; when memory is unavailable (or the {@code storeSelector} directs
     * it), the value is written to the configured {@link OffHeapStore} instead.
     *
     * <p>Values that could not be placed even in an otherwise empty cache &mdash; because the
     * serialized form exceeds the entire off-heap capacity, or because its slot-rounded chunks need
     * more 1 MB segments than the region has &mdash; never attempt the in-memory placement (no
     * amount of vacating could make them fit) and go straight to the disk fallback, if allowed.
     * They never trigger pressure eviction. A successful disk write still replaces a prior
     * in-memory entry for the same key. With no store or selector, the paired Kryo defaults
     * return {@code false} before allocating a serialization buffer for a stock fixed-width
     * primitive array whose encoded body exceeds the native region or the serialization
     * buffer's maximum array size. Raw {@code byte[]} values bypass serialization.
     *
     * <p><b>Replacement failure:</b> a failed replacement never loses the prior entry itself (though a
     * replacement rejected for lack of memory may schedule a vacate pass, which may evict the prior
     * entry like any other least-recently-accessed one). The new
     * entry is installed atomically with the retirement of the old one, and a failed or throwing
     * disk write leaves the prior mapping and its bytes unchanged per the {@link OffHeapStore#put}
     * contract. There are four exceptions to "a throwing put changed nothing". One is a failure of
     * the key methods described under <i>Key requirements</i> below, which can arrive after the
     * replacement has already been applied. Another is an {@link Error} (such as
     * {@link OutOfMemoryError}) raised after a disk write has overwritten a disk-backed prior
     * entry's bytes: that prior entry is then removed along with those bytes (or, if the store's
     * removal fails too, the bytes are left for the next {@link #clear()} or {@link #close()} to
     * remove), so the key reads as a miss instead of returning the value of the failed put. The
     * third is a failure releasing a memory-backed prior entry's native slots: the replacement is
     * completed (the new value is stored and counted) and the release failure is thrown afterwards;
     * only the slot whose release failed stays allocated. Finally, an {@link Error} from logging
     * a failed cleanup of the prior disk entry can propagate after the new value is stored and counted.
     *
     * <p>Non-positive {@code liveTime}/{@code maxIdleTime} values mean "no expiration"/"no idle
     * limit". For a {@link ByteBuffer} value, the bytes from index 0 up to the current position
     * are stored; the buffer's position, limit, and mark are left unchanged. A {@code byte[]} value
     * and a buffer's contents are read while the put runs, so
     * neither the bytes nor the buffer's state may be modified during the put (including by the
     * {@code storeSelector}); the stored copy is independent of later modifications. An entry's expiration
     * clock starts only after its serialized bytes have been copied to native memory or, for a
     * disk-routed value, after the store write has completed; map installation follows.
     *
     * <p>An unchecked exception thrown by serialization, by the {@code storeSelector}, or by
     * the {@link OffHeapStore} write is propagated, leaving any prior mapping unchanged. A failed store
     * write of a value that found no free memory also schedules a vacate pass, as a rejected one does.
     * If submission fails, the store exception remains primary. Failures installing a successfully
     * written value or retiring its predecessor do not schedule a pass.
     *
     * <p><b>Key requirements:</b> keys must implement {@code hashCode}, {@code equals}, and, for a
     * {@link Comparable} key, {@code compareTo} consistently and without throwing. The internal
     * index also calls them while serving other keys' operations ({@code compareTo} when a bin of
     * colliding keys is converted to a tree), so such a failure can surface from a put of another
     * key. That put then propagates the failure unchanged (an {@link Error} included), but its
     * value may already have been mapped (replacing any prior entry); such a value is counted in
     * {@code putCount} like any stored value and stays readable until it is replaced or removed,
     * possibly by a concurrent operation on the same key. Otherwise the value's memory slots and
     * counters are released and its store bytes removed. If that removal fails (the key's lookup
     * fails again, or the store's {@code remove} throws), the bytes, unreachable through the cache,
     * are removed by a later {@link #clear()} or by {@link #close()} (if the store's {@code remove}
     * fails during {@code close()}, that failure is logged and the bytes stay). Until then the cache
     * keeps a reference to each such key, and logs a warning when their number first reaches 1,024
     * and again each time it doubles; the count restarts once a {@code clear()} has removed them all.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, Account> cache = OffHeapCache.<String, Account>builder().capacityInMB(64).build();
     * cache.put("a", account, 60_000, 10_000);  // returns true: expires 60 s after the put, or after 10 s unread
     * cache.put("b", account, 0, 0);            // returns true: never expires
     * cache.put("a", otherAccount, 0, 0);       // returns true: replaces "a" and its expiration settings
     * cache.put("c", null, 0, 0);               // throws IllegalArgumentException
     *
     * // Without an OffHeapStore, a put that finds no free slot can trigger asynchronous
     * // eviction. The caller must retry the write after space becomes available.
     * }</pre>
     *
     * @param key the key; must not be {@code null}
     * @param value the value; must not be {@code null}
     * @param liveTime the TTL in milliseconds; {@code <= 0} means no expiration
     * @param maxIdleTime the maximum idle time in milliseconds; {@code <= 0} means no idle limit
     * @return {@code true} if the value was stored (in memory or on disk); {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed, or memory pressure triggers
     *         submission of a vacate task after the shared async executor has been shut down
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}, or if
     *                                  {@code storeSelector} returns {@code null} or a value outside 0..2
     * @throws RuntimeException if serialization, the store selector, the native-memory copy, or the
     *         backing-store write throws an unchecked exception, or if the key's {@code hashCode},
     *         {@code equals}, or {@code compareTo} (or a colliding key's {@code compareTo}) throws one
     *         while the value is being mapped
     * @throws StackOverflowError if the default Kryo serializer encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}; the cache is left unchanged
     * @throws RejectedExecutionException if the put fails under memory pressure and the shared
     *         executor rejects the vacate task
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError, RejectedExecutionException {
        Throwable failure = null;
        lifecycleLock.readLock().lock();
        try {
            assertNotClosed();

            N.checkArgNotNull(key, cs.key);
            N.checkArgNotNull(value, cs.value);

            return doPut(key, value, liveTime, maxIdleTime);
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            finishOperation(failure);
        }
    }

    /**
     * Serializes and stores an already-validated key and value with the requested expiration limits.
     *
     * @throws RuntimeException if serialization, the store selector, the native-memory copy, or the
     *         backing-store write throws an unchecked exception
     * @throws IllegalArgumentException if the store selector returns {@code null} or a value outside 0..2
     * @throws IllegalStateException if memory pressure triggers a vacate task after the shared async executor has been shut down
     * @throws RejectedExecutionException if memory pressure triggers a vacate task that the executor rejects
     */
    private boolean doPut(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws RuntimeException, IllegalArgumentException, IllegalStateException, RejectedExecutionException {
        // A non-positive liveTime/maxIdleTime means "no expiration" per the documented contract;
        // ActivityPrint rejects values <= 0, so translate to Long.MAX_VALUE.
        final long effectiveLiveTime = liveTime > 0 ? liveTime : Long.MAX_VALUE;
        final long effectiveMaxIdleTime = maxIdleTime > 0 ? maxIdleTime : Long.MAX_VALUE;

        // Both default readers use this recorded type. The type registry may resolve a date
        // subclass to its JDK base class even when the writer saw the original subclass.
        @SuppressWarnings("unchecked")
        final Type<V> type = value instanceof byte[] ? (Type<V>) BYTE_ARRAY_TYPE
                : value instanceof ByteBuffer ? (Type<V>) BYTE_BUFFER_TYPE
                        : value instanceof final Enum<?> enumValue ? (Type<V>) N.typeOf(enumValue.getDeclaringClass()) : N.typeOf((Class<V>) value.getClass());

        ByteArrayOutputStream os = null;

        try {
            final byte[] source;
            final int bytesOffset;
            final int size;

            if (type == BYTE_ARRAY_TYPE) {
                source = (byte[]) value;
                bytesOffset = 0;
                size = source.length;
            } else if (type == BYTE_BUFFER_TYPE) {
                final ByteBuffer bb = (ByteBuffer) value;
                size = bb.position();
                source = bb.hasArray() ? bb.array() : null;
                bytesOffset = source == null ? 0 : bb.arrayOffset();
            } else {
                // Selectors and disk stores still need the actual serialized size and bytes.
                if (KRYO_AVAILABLE && type.isPrimitiveArray() && serializer == SERIALIZER && offHeapStore == null && storeSelector == null
                        && CacheKryo.exceedsOffHeapArrayLimit(CacheKryo.sharedParser(), value.getClass(), Array.getLength(value), capacityInBytes)) {
                    return false;
                }

                os = Objectory.createByteArrayOutputStream();
                if (usesJsonWriter && !KryoFallback.isChecked()) {
                    deferWarning(KRYO_FALLBACK_WARNING, null);
                }
                serializer.accept(value, os);
                source = os.array();
                bytesOffset = 0;
                size = os.size();
            }

            final int selectedStore = selectedStoreOf(key, value, size);

            // A value that needs more segments than the entire off-heap region has can never fit,
            // no matter how many entries a vacate pass frees; skip the memory attempt entirely.
            final boolean canBeStoredInMemory = selectedStore != STORE_DISK_ONLY && canEverFitInMemory(size);
            final boolean canBeStoredToDisk = selectedStore != STORE_MEMORY_ONLY && offHeapStore != null;

            // A direct or read-only buffer needs staging only after we have reserved slots or
            // committed to trying the disk tier. A rejected put need not read its payload at all.
            final ByteBuffer buffer = source == null ? (ByteBuffer) value : null;

            if (canBeStoredInMemory) {
                // Allocate the compute's result before reserving any slot so a failure here
                // cannot strand unpublished native memory.
                final PutState<V> state = new PutState<>();
                final boolean singleSlot = size <= maxBlockSize;
                final long firstSlot;
                final long[] extraSlots;

                if (singleSlot) {
                    firstSlot = allocateSingleSlot(slotSizeOfSingle(size));
                    extraSlots = null;
                } else {
                    extraSlots = allocateSlots(size);
                    firstSlot = extraSlots == null ? Entry.NO_SLOT : extraSlots[0];
                }

                if (firstSlot != Entry.NO_SLOT) {
                    final Entry<V> entry = createMemoryEntry(type, size, effectiveLiveTime, effectiveMaxIdleTime, firstSlot, extraSlots, source, bytesOffset,
                            buffer);

                    try {
                        // Release the pooled serialization buffer before entering the map compute (which may
                        // contend on a bin lock or remove a prior disk entry on I/O). Kept inside the try block
                        // with os nulled first so an OOM in Objectory.recycle still releases entry's native slots
                        // and never double-recycles in finally.
                        if (os != null) {
                            final ByteArrayOutputStream toRecycle = os;
                            os = null;
                            Objectory.recycle(toRecycle);
                        }

                        entries.compute(key, (k, old) -> {
                            installReplacement(k, old, entry, state);
                            return entry;
                        });
                    } catch (final Throwable e) {
                        finishCleanupAfterFailure(state, e);
                        // Throwable, as in runMaintenance: code written in Kotlin (or using sneaky
                        // throws) can throw a checked exception undeclared, and it must not strand the
                        // slots either. Rethrown afterwards, so nothing is swallowed.
                        if (state.installed == null) {
                            // A throwing key hashCode/equals aborts the compute before the lambda
                            // installs the entry; release its freshly allocated slots. As in
                            // maybePromoteToMemory, a cleanup failure is attached, never substituted.
                            CacheCleanup.collect(e, () -> discardUninstalledMemoryEntry(entry));
                        } else if (storedAfterFailure(key, entry, e)) {
                            // The value reached the map although the put throws. Count it like any stored value.
                            putCount.increment();
                        }

                        throw e;
                    }

                    putCount.increment();
                    finishCleanup(state);
                    return true;
                }
            }

            if (canBeStoredToDisk) {
                // A store can retain the array. Never pass a pooled serializer buffer or the
                // caller's mutable array, even when it already has exactly the required length.
                final byte[] bytes = source == null ? bufferBytes(buffer, size)
                        : (size == 0 ? N.EMPTY_BYTE_ARRAY : N.copyOfRange(source, bytesOffset, bytesOffset + size));

                if (os != null) {
                    final ByteArrayOutputStream toRecycle = os;
                    os = null;
                    Objectory.recycle(toRecycle);
                }

                if (putToDisk(key, type, bytes, effectiveLiveTime, effectiveMaxIdleTime, selectedStore == STORE_DISK_ONLY)) {
                    return true;
                }
            }

            if (canBeStoredInMemory) {
                // The put failed under genuine memory pressure (the value could fit an empty
                // cache, and no disk store absorbed it): reclaim space asynchronously so
                // subsequent puts can succeed.
                vacate();
            }

            return false;
        } finally {
            Objectory.recycle(os);
        }
    }

    /** Captures cleanup results inside a map update without calling a logger under the bin lock. */
    private static class CleanupState {
        int orphanCountForWarning;
        Exception storeRemovalFailure;
        Throwable deferredFailure;
    }

    /** Per-put or promotion state shared with the map's synchronous compute callback. */
    private static final class PutState<T> extends CleanupState {
        Entry<T> installed;
        boolean storeWritten;
        boolean storeWriteFailed;
        long writeMillis = -1L;
    }

    /**
     * Publishes a replacement when the old bytes are still intact. Installs the new entry first, so
     * the old one is retired only once its replacement is accounted for. A slot-release failure
     * happens after the old entry is retired and must be reported only after the map has linked the
     * replacement. A still-live disk entry instead requires aborting the compute and discarding the
     * new entry.
     */
    private void installReplacement(final K key, final Entry<V> old, final Entry<V> entry, final PutState<V> state) {
        install(entry);
        state.installed = entry;
        if (old != null) {
            try {
                free(key, old, FreeCause.REPLACED, state);
            } catch (final Throwable releaseFailure) {
                if (!old.freed) {
                    rethrowUnchecked(releaseFailure);
                }
                state.deferredFailure = releaseFailure;
            }
        }
    }

    /** A map failure can happen after it linked the entry. Preserve the original failure in either case. */
    private boolean storedAfterFailure(final K key, final Entry<V> entry, final Throwable failure) {
        try {
            return discardIfUnlinked(key, entry);
        } catch (final Throwable cleanupFailure) {
            CacheCleanup.suppressOnce(failure, cleanupFailure);
            return false;
        }
    }

    /**
     * Validates and returns the storage routing for one put: 0 (default), 1 (memory only), or 2 (disk only).
     *
     * @throws RuntimeException if the configured store selector throws an unchecked exception
     * @throws IllegalArgumentException if the store selector returns {@code null} or a value outside 0..2
     */
    private int selectedStoreOf(final K key, final V value, final int size) throws RuntimeException, IllegalArgumentException {
        if (storeSelector == null) {
            return STORE_DEFAULT;
        }

        final Integer selected = storeSelector.apply(key, value, size);

        if (selected == null || selected < STORE_DEFAULT || selected > STORE_DISK_ONLY) {
            throw new IllegalArgumentException("storeSelector must return 0 (default), 1 (memory only), or 2 (disk only), but returned: " + selected);
        }

        return selected;
    }

    /**
     * Writes a value to the disk store and installs its entry, atomically with the retirement of
     * any prior same-key entry. The whole protocol runs inside the map's per-key {@code compute},
     * which serializes concurrent same-key spills. When the prior entry is disk-backed, its
     * monitor is held across the overwriting store write and its retirement, so no reader can
     * fetch the new bytes against the prior entry's metadata. A failed or throwing write leaves
     * the prior mapping (and, per the {@link OffHeapStore#put} contract, the prior bytes)
     * completely untouched. If the write succeeds but the replacement entry cannot be created or
     * installed (for example, an {@link OutOfMemoryError}), a memory-backed or absent prior stays
     * as it was and the just-written bytes are removed; a disk-backed prior, whose bytes the write
     * has already overwritten, is retired together with them, so the key reads as a miss rather
     * than as the failed value (see {@link #retireOverwrittenDiskEntry}). If the map fails after
     * the entry was installed, an entry it did not link is discarded together with its store
     * bytes (see {@link #discardIfUnlinked}).
     *
     * @param bytesToStore a private, exactly sized array that the store may retain
     * @return {@code true} if the value was stored and installed
     * @throws RuntimeException if the backing-store write throws an unchecked exception
     */
    private boolean putToDisk(final K key, final Type<V> type, final byte[] bytesToStore, final long liveTime, final long maxIdleTime, final boolean diskOnly)
            throws RuntimeException {
        final int size = bytesToStore.length;
        final PutState<V> state = new PutState<>();

        try {
            entries.compute(key, (k, old) -> {
                if (old != null && !old.isMemory()) {
                    // The write overwrites the prior entry's bytes under the same store key: exclude
                    // the prior's readers for the write AND the retirement, so they either complete
                    // before the overwrite or observe the entry as freed.
                    synchronized (old) {
                        old.lockWrite();
                        try {
                            if (!timedStorePut(k, bytesToStore, state)) {
                                return old;
                            }

                            try {
                                final Entry<V> entry = new Entry<>(type, size, liveTime, maxIdleTime, diskOnly);
                                // The bytes now belong to the new entry; do not remove them.
                                free(k, old, FreeCause.REPLACED, null);
                                install(entry);
                                state.installed = entry;
                                return entry;
                            } catch (final Throwable e) {
                                // The store write above already replaced old's bytes, so old must not stay
                                // mapped. Keeping it (as the memory-prior branch does) would serve the
                                // failed put's bytes under old's type/size/TTL: a wrong value for an equal
                                // size, an IllegalStateException on every read otherwise. Retire old
                                // together with those bytes (a miss) and rethrow once the compute is done.
                                retireOverwrittenDiskEntry(k, old, e, state);

                                if (!old.freed) {
                                    // Defensive: retiring without a store call has no failing
                                    // step before it marks old freed, and recording the orphaned
                                    // key runs only after it. Should old still be live, abort with the
                                    // mapping unchanged rather than drop a live entry.
                                    rethrowUnchecked(e);
                                }

                                state.deferredFailure = e;
                                return null;
                            }
                        } finally {
                            old.unlockWrite();
                        }
                    }
                } else {
                    if (!timedStorePut(k, bytesToStore, state)) {
                        return old; // The prior mapping and its bytes are untouched.
                    }

                    final Entry<V> entry = new Entry<>(type, size, liveTime, maxIdleTime, diskOnly);
                    installReplacement(k, old, entry, state);
                    return entry;
                }
            });
        } catch (final Throwable e) {
            finishCleanupAfterFailure(state, e);
            if (state.installed != null) {
                if (storedAfterFailure(key, state.installed, e)) {
                    recordDiskPut(state.writeMillis);
                }
            } else if (state.storeWritten) {
                // Store bytes were written before an OOM/Error aborted Entry creation or install;
                // remove them unless a disk mapping still owns the key.
                CacheCleanup.collect(e, () -> removeStoreBytesAfterFailedPut(key));
            } else if (state.storeWriteFailed && !diskOnly && canEverFitInMemory(size)) {
                // Only a failed spill leaves memory pressure unresolved. Schedule outside compute,
                // after releasing the bin lock and any prior disk entry's write lock.
                vacateAfterStoreFailure(e);
            }

            throw e;
        }

        if (state.installed != null) {
            recordDiskPut(state.writeMillis);
        }
        finishCleanup(state);
        return state.installed != null;
    }

    /**
     * Retires a disk-backed entry whose store bytes a same-key write has just overwritten, after
     * the replacement entry could not be created or installed. Caller holds the key's map-bin lock
     * and {@code old}'s monitor and returns {@code null} from its compute when {@code old} ends up
     * freed. Cleanup failures are attached to {@code failure} as suppressed.
     *
     * <p>If {@code old} is still live, {@link #free} removes it together with the overwritten bytes
     * (a store {@code Exception} is logged and the key recorded for another attempt).
     * If the store's {@code remove} throws an {@link Error} instead, {@code free} leaves {@code old}
     * live; it is then retired without touching the store and the key is recorded, so the next
     * {@link #clear()} or {@link #close()} retries removing those unowned bytes. If an install
     * failure struck after {@code old} was already freed, the overwritten bytes belong to no entry
     * and are removed directly; a failed removal records the key the same way.
     */
    private void retireOverwrittenDiskEntry(final K key, final Entry<V> old, final Throwable failure, final CleanupState state) {
        if (!old.freed) {
            CacheCleanup.collect(failure, () -> free(key, old, FreeCause.REMOVED, state));

            if (!old.freed) {
                // The store's remove threw an Error, so free() left old live. Keeping it mapped
                // would still serve the failed put's bytes; retire it without the store
                // call and leave the bytes, now unowned, to the orphaned-key retry. Retire FIRST,
                // as its own step: if recording the key fails too (e.g. an OOM growing the set),
                // the worst case is untracked store bytes, never a wrong read.
                CacheCleanup.collect(failure, () -> free(key, old, FreeCause.REMOVED, null));
                state.orphanCountForWarning = recordOrphanedStoreKeyAfter(key, failure);
            }
        } else {
            CacheCleanup.collect(failure, () -> {
                try {
                    offHeapStore.remove(key);
                } catch (final Throwable cleanupFailure) {
                    state.orphanCountForWarning = recordOrphanedStoreKeyAfter(key, cleanupFailure);
                    throw cleanupFailure;
                }
            });
        }
    }

    private void recordDiskPut(final long writeMillis) {
        putCountToDisk.increment();

        if (writeMillis >= 0) {
            writeToDiskTimes.record(writeMillis);
        }

        putCount.increment();
    }

    /**
     * Performs one store write, recording the elapsed milliseconds of the successful call into
     * {@code state.writeMillis} when disk timing is enabled. Measures only {@link OffHeapStore#put},
     * excluding serialization and the unsuccessful in-memory placement work that preceded the
     * disk fallback.
     *
     * @throws RuntimeException if the backing-store write throws an unchecked exception
     */
    private boolean timedStorePut(final K key, final byte[] bytes, final PutState<V> state) throws RuntimeException {
        final long startedAt = statsTimeOnDisk ? System.nanoTime() : 0L;
        try {
            state.storeWritten = offHeapStore.put(key, bytes);
        } catch (final Throwable failure) {
            state.storeWriteFailed = true;
            throw failure;
        }

        if (statsTimeOnDisk && state.storeWritten) {
            state.writeMillis = elapsedMillisSince(startedAt);
        }

        return state.storeWritten;
    }

    // -------------------------------------------------------------------------- other Cache ops

    /**
     * Removes the cache entry associated with the specified key, if present, releasing its memory
     * slots or disk bytes. The mapping is removed even if the {@link OffHeapStore} fails to remove
     * the disk bytes. The cache retains the key for a guarded retry at {@link #clear()} or
     * {@link #close()} and logs the exception after removing the mapping and releasing the
     * lifecycle lock. An {@link Error} from either cleanup warning propagates after retirement.
     * An {@link Error} thrown by the store leaves the entry in place, so the removal can be retried.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.put("k", new byte[] { 1 });         // returns true
     * cache.remove("k");                        // frees the entry's slots (or its store bytes)
     * cache.getOrNull("k");                     // returns null
     * cache.remove("absent");                   // no-op
     * }</pre>
     *
     * @param key the key whose mapping is to be removed; must not be {@code null}
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException {
        Throwable failure = null;
        lifecycleLock.readLock().lock();
        try {
            assertNotClosed();

            N.checkArgNotNull(key, cs.key);

            new MappingRemoval().accept(key, null);
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            finishOperation(failure);
        }
    }

    /**
     * Returns whether the cache contains a live (non-expired) mapping for the specified key.
     * This is a read-only probe: an expired entry encountered here is reported as absent but is
     * left for the maintenance pass or the next {@code get} to remove. Like
     * {@link #getOrNull(Object)}, it never reports {@code false} for a key that stays mapped while
     * a same-key put or a promotion back into memory replaces its entry; to tell, it may wait for a
     * replacement it observes half-done to finish (including that put's {@link OffHeapStore} write).
     * It reads neither native memory nor the store itself.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.put("k", new byte[] { 1 }, 1_000, 0);   // expires one second after insertion
     * cache.containsKey("k");                       // returns true while the entry is live
     * // After expiration, before the next maintenance pass or get
     * cache.containsKey("k");                       // returns false even if keySet() still includes "k"
     * }</pre>
     *
     * @param key the key to test; must not be {@code null}
     * @return {@code true} if a live mapping exists
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        Entry<V> entry = entries.get(key);

        while (entry != null) {
            if (!entry.freed) {
                if (!entry.isExpired()) {
                    return true;
                }

                // Read without the entry's lock, so a same-key put may have retired this entry
                // between the freed check and the expiry check. An entry still unfreed after it was
                // seen expired was still mapped then (a retirement sets freed before it unlinks), so
                // the key really was absent; a retired one is replaced by whatever now maps the key.
                if (!entry.freed) {
                    return false;
                }
            }

            entry = successorOf(key, entry);
        }

        return false;
    }

    /**
     * Returns the entry that now maps {@code key} in place of {@code retired}, which a read found
     * freed, or {@code null} if the key is unmapped or still maps to {@code retired}. Every
     * retirement of a reachable entry (close() aside) happens inside the key's {@code compute},
     * which publishes the successor only when it returns, so a lookup that still finds
     * {@code retired} waits for that compute by taking the key's bin lock. If {@code retired} is still mapped after that, it stays
     * mapped (a removal whose slot release failed leaves a freed entry mapped until the next
     * mutation of the key), which reads as absent. Caller holds no entry monitor.
     */
    private Entry<V> successorOf(final K key, final Entry<V> retired) {
        Entry<V> current = entries.get(key);

        if (current == retired) {
            current = entries.computeIfPresent(key, (_, mapped) -> mapped);
        }

        return current == retired ? null : current;
    }

    /**
     * Returns a snapshot of all keys currently held in the cache, including keys of entries
     * spilled to disk. The returned set is a copy: subsequent cache changes are not reflected in
     * it, and it may include keys of entries that have expired but not yet been swept.
     *
     * @return a snapshot of the cache keys; never {@code null}
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public Set<K> keySet() throws IllegalStateException {
        assertNotClosed();

        return new HashSet<>(entries.keySet());
    }

    /**
     * Returns the number of entries currently held in the cache (including disk-backed entries,
     * and entries that have expired but not yet been swept).
     *
     * @return the current entry count
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public int size() throws IllegalStateException {
        assertNotClosed();

        return currentEntryCount();
    }

    /** The live-entry gauge (memory + disk), clamped to the int range without long overflow. */
    private int currentEntryCount() {
        return saturatedEntryCount(Math.max(0L, sizeInMemory.get()), Math.max(0L, sizeOnDisk.get()));
    }

    private static int saturatedEntryCount(final long memEntries, final long diskEntries) {
        return memEntries > Integer.MAX_VALUE - diskEntries ? Integer.MAX_VALUE : (int) (memEntries + diskEntries);
    }

    /**
     * Removes all entries, releasing their memory slots and disk bytes, and reclaims the
     * now-empty segments for reuse by any slot size. As with {@link #remove(Object)}, a failure of
     * the {@link OffHeapStore} to remove an entry's disk bytes is logged rather than propagated,
     * while an {@link Error} thrown by the store propagates and leaves that entry, and any not yet
     * visited, in place. Entries put concurrently with this call may survive it. A read that
     * promotes an entry to memory does not protect that entry from removal. This call also
     * retries removing store bytes left behind by a previous failed disk put or removal.
     * A newer disk mapping takes over responsibility for its key, so the sweep attempts its
     * removal once. New failures are deferred to a subsequent {@code clear()} or {@link #close()}.
     * A key whose retry fails again, in its lookup or in the store's {@code remove}, stays recorded
     * for the next {@code clear()} or {@link #close()}. Such failures are reported by one summary
     * warning per call, except that the first {@link Error} among them is rethrown once every
     * recorded key has been tried. The retry runs even when removing the entries throws; that
     * failure is then rethrown, with any retry failure attached to it as suppressed.
     * Repeated store removal warnings are summarized after releasing the lifecycle lock.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.put("a", new byte[100]);            // returns true
     * cache.put("b", new byte[10_000]);         // returns true (a multi-slot value)
     * cache.clear();                            // releases occupied slots for reuse
     * cache.size();                             // returns 0
     * cache.stats().occupiedSlots();            // returns {} (every segment is free again)
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public void clear() throws IllegalStateException {
        Throwable failure = null;
        lifecycleLock.readLock().lock();
        try {
            assertNotClosed();

            // Drain pre-existing orphaned keys before sweeping live entries so a disk removal that
            // fails during this clear() is deferred to the next clear() or close() instead of being
            // retried immediately during the same outage (which would double failing store I/O and warnings).
            List<K> orphanedToRetry = Collections.emptyList();
            try {
                orphanedToRetry = drainOrphanedStoreKeysForRetry();
            } catch (final Throwable e) {
                failure = e;
            }

            boolean retriedOrphans = orphanedToRetry.isEmpty();
            try {
                // While the live mapping is still visible it owns the bytes, including for
                // equal but distinct key objects. After the sweep we could no longer distinguish
                // it from a stale orphan, and would delete twice or retain a spurious failed retry.
                final Error lookupFailure = !retriedOrphans && sizeOnDisk.get() > 0 ? discardReownedStoreKeys(orphanedToRetry) : null;

                // Run each cleanup step once in order, retaining the first failure and attaching later ones
                // as suppressed so a reclaimEmptySegments() failure never runs reclamation a second time.
                failure = CacheCleanup.collect(failure, () -> entries.forEach(new MappingRemoval()));
                failure = CacheCleanup.collect(failure, this::reclaimEmptySegments);
                if (!retriedOrphans) {
                    failure = mergeFailure(failure, lookupFailure);
                    retriedOrphans = true;
                    // Retire the batch even if every key was reclaimed. Avoid allocating a
                    // cleanup lambda here and preserve any pending interrupt from earlier steps.
                    final boolean interrupted = Thread.currentThread().isInterrupted() || failure instanceof InterruptedException;
                    try {
                        retryOrphanedStoreKeys(orphanedToRetry);
                    } catch (final Throwable e) {
                        failure = mergeFailure(failure, e);
                    } finally {
                        if (interrupted && !Thread.currentThread().isInterrupted()) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            } finally {
                if (!retriedOrphans) {
                    restoreUnretriedOrphanedStoreKeys(orphanedToRetry);
                }
            }

            if (failure != null) {
                rethrowUnchecked(failure);
            }
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            finishOperation(failure);
        }
    }

    private void finishOperation(final Throwable failure) {
        lifecycleLock.readLock().unlock();
        // Callbacks can throw an undeclared InterruptedException even when no rollback
        // or pressure eviction runs. Preserve the signal on every path back to the caller.
        if (failure instanceof InterruptedException && !Thread.currentThread().isInterrupted()) {
            Thread.currentThread().interrupt();
        }
        reportCleanupWarnings(failure, WarningContext.OPERATION);
    }

    /**
     * Returns whether this cache has been closed.
     *
     * @return {@code true} if the cache is closed
     */
    @Override
    public boolean isClosed() {
        return closed;
    }

    /**
     * Deliberately decommissions this application-scoped cache before JVM termination. It cancels
     * the maintenance task, removes the JVM shutdown hook, frees every entry (removing disk-backed
     * entries' bytes from the store, along with any bytes a failed put or removal left behind),
     * deallocates the native region, and closes the configured
     * {@link OffHeapStore}, if any. If the cache remains active for the application lifetime, the
     * registered shutdown hook invokes this method automatically during JVM shutdown.
     * Every entry and cleanup step is attempted even when an earlier one fails. The entry index
     * is cleared even if an entry cannot be released. As with {@link #remove(Object)}, an
     * exception other than an {@link Error} from removing disk bytes is logged rather than propagated.
     * Repeated removal warnings are summarized after releasing the lifecycle write lock.
     * Other cleanup failures propagate, with the first failure retaining later distinct failures
     * as suppressed exceptions when enough heap is available. The cache releases its references to
     * the store and configured callbacks even when closing the store fails. This method is idempotent.
     * It preserves the caller's interrupt status even if a store callback clears it during shutdown.
     * This includes interruptions observed while waiting for exclusive access or between callbacks.
     *
     * <p><b>Reentrant callback restriction:</b> a serializer, store selector, or other callback
     * invoked from an operation holding this cache's lifecycle read lock must not close the cache
     * synchronously (a read-to-write lock upgrade is unsupported); such a call fails immediately
     * with {@link IllegalStateException}. The one exception is the store calls {@code close()} itself
     * makes (removing disk-backed entries and closing the store): the cache is already marked closed
     * and this thread holds the write lock, so a nested {@code close()} there returns at once.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]>builder().capacityInMB(64).build();
     * cache.put("k", new byte[] { 1 });         // returns true
     * cache.close();                            // releases the native region and closes the store, if any
     * cache.isClosed();                         // returns true
     * cache.close();                            // no-op (idempotent)
     * cache.getOrNull("k");                     // throws IllegalStateException
     * }</pre>
     *
     * @throws IllegalStateException if the current thread attempts to close the cache while it is
     *                               executing a cache operation or callback
     * @throws RuntimeException if canceling maintenance, removing the shutdown hook, deallocating
     *         native memory, closing the configured store, or logging the removal warnings throws a
     *         runtime exception. (Exceptions other than {@link Error} from removing disk entries' or
     *         orphaned keys' backing bytes are logged rather than thrown.) Later distinct cleanup
     *         failures are suppressed on the first failure when enough heap is available
     */
    @Override
    public void close() throws IllegalStateException, RuntimeException {
        // ReentrantReadWriteLock does not support upgrading a held read lock to its write lock;
        // fail fast instead of deadlocking on ourselves.
        if (lifecycleLock.getReadHoldCount() > 0) {
            throw new IllegalStateException("Cannot close this off-heap cache reentrantly while the current thread is executing a cache operation or callback");
        }

        final CloseFailures failures = new CloseFailures();
        lifecycleLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }

            // Create every step while the cache can still be closed again. Creating one allocates, so
            // on an exhausted heap a step created later could fail outside run() and skip the native
            // deallocation, which no later close() would retry.
            final Runnable[] steps = { this::cancelMaintenance, this::removeShutdownHook, () -> removeAllEntriesOnClose(failures), this::releaseEntryIndex,
                    () -> removeOrphanedStoreBytesOnClose(failures), this::releaseAllocatorMetadata, this::deallocate, this::closeStoreAndReleaseCallbacks };

            closed = true;

            for (final Runnable step : steps) {
                failures.run(step);
            }

            if (failures.first != null) {
                rethrowUnchecked(failures.first);
            }
        } finally {
            lifecycleLock.writeLock().unlock();
            if (failures.interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
            reportCleanupWarnings(failures.first, WarningContext.CLOSE);
        }
    }

    /** One accumulator for all entries, orphaned keys and resources released during close. */
    private static final class CloseFailures {
        private Throwable first;
        private IdentityHashMap<Throwable, Boolean> suppressed;
        private boolean interrupted;

        // A close can be interrupted while queued for the write lock. A store callback
        // can also set the flag and the next callback can consume it. Remember either
        // signal without re-interrupting every subsequent cleanup attempt.
        void rememberInterrupt() {
            interrupted |= Thread.currentThread().isInterrupted();
        }

        void rememberInterrupt(final Throwable failure) {
            interrupted |= failure instanceof InterruptedException;
        }

        void run(final Runnable step) {
            rememberInterrupt();
            try {
                step.run();
            } catch (final Throwable failure) {
                record(failure);
            }
        }

        void record(final Throwable failure) {
            interrupted |= failure instanceof InterruptedException;
            if (first == null) {
                first = failure;
            } else if (first != failure) {
                try {
                    // A store can rethrow one instance for thousands of keys. Allocate only on a
                    // second distinct failure and avoid copying the growing suppressed list per key.
                    // Populate locally before publishing so an OOM in getSuppressed()/put() cannot
                    // leave the field non-null and missing earlier suppressed exceptions.
                    if (suppressed == null) {
                        final IdentityHashMap<Throwable, Boolean> map = new IdentityHashMap<>(4);
                        for (final Throwable previous : first.getSuppressed()) {
                            map.put(previous, Boolean.TRUE);
                        }
                        suppressed = map;
                    }
                    if (suppressed.put(failure, Boolean.TRUE) == null) {
                        first.addSuppressed(failure);
                    }
                } catch (final OutOfMemoryError ignored) {
                    // Lose a secondary failure rather than the remaining steps. The cache is already
                    // marked closed, so no later close() would deallocate the native region.
                }
            }
        }
    }

    private void cancelMaintenance() {
        final ScheduledFuture<?> future = maintenanceFuture;
        if (future != null) {
            maintenanceFuture = null;
            // The caller's exclusive lifecycle hold means no pass is inside the cache. An interrupt
            // could reach only a pass that has unlocked and is delivering its warnings to the logger.
            future.cancel(false);
        }
    }

    private void closeStoreAndReleaseCallbacks() {
        try {
            if (offHeapStore != null) {
                // Both close and constructor rollback preserve interrupts across cleanup steps.
                offHeapStore.close();
            }
        } finally {
            // Only the outermost close reaches this step. A nested close from store.remove
            // must leave the store attached for the rest of the shutdown sweep.
            offHeapStore = null;
            serializer = null;
            deserializer = null;
            storeSelector = null;
            testerForLoadingItemFromDiskToMemory = null;
        }
    }

    private void releaseEntryIndex() {
        // ConcurrentHashMap.clear() keeps its largest bucket table. A closed cache can remain
        // referenced for the application's lifetime, so detach the table in constant time.
        try {
            entries = new ConcurrentHashMap<>();
        } catch (final OutOfMemoryError failure) {
            // The old table may have to stay. Still release the keys and entry metadata.
            entries.clear();
            throw failure;
        }
    }

    /** A closed cache may remain referenced by the application. Drop the segment tables and vacancy lists too. */
    private void releaseAllocatorMetadata() {
        // A stats() call admitted before close may still be reading the segment table.
        synchronized (allocatorLock) {
            dedicatedSegments.clear();
            dedicatedSegmentCount = 0;
            segments = NO_SEGMENTS;
            vacancyHeads = NO_SEGMENTS;
            vacancyTails = NO_SEGMENTS;
            emptyDedicatedSegmentCount = 0;
            classesWithEmptySegments.clear();
        }
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void rethrowUnchecked(final Throwable failure) throws E {
        throw (E) failure;
    }

    private void removeShutdownHook() {
        if (shutdownHook != null) {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
            } catch (final IllegalStateException e) {
                // The JVM is already shutting down (we are likely running INSIDE the hook).
                if (logger.isDebugEnabled()) {
                    logger.debug("Could not remove shutdown hook because the JVM is already shutting down; ignoring", e);
                }
            } finally {
                shutdownHook = null;
            }
        }
    }

    private static Throwable mergeFailure(final Throwable earlierFailure, final Throwable failure) {
        if (earlierFailure == null) {
            return failure;
        }
        // Deferred diagnostics run after releasing the lifecycle lock and can repeat a
        // failure already recorded by the store or another cleanup phase.
        CacheCleanup.suppressOnce(earlierFailure, failure);
        return earlierFailure;
    }

    // ------------------------------------------------------------------------------------ stats

    /**
     * Samples entry counts, hit, miss and eviction counters, memory and disk usage, disk I/O
     * timing aggregates and per-segment slot occupancy. Calling {@link #clear()} releases
     * entries while preserving cumulative counters and timing aggregates.
     *
     * <p><b>&#9888;&#65039; Non-atomic snapshot:</b> counters are sampled independently, so
     * relationships between fields are conceptual invariants that may not hold exactly while the
     * cache is being updated concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]>builder().capacityInMB(64).build();
     * cache.put("k", new byte[100]);            // returns true
     * cache.getOrNull("k");                     // a hit
     * cache.getOrNull("absent");                // a miss
     *
     * OffHeapCacheStats stats = cache.stats();
     * stats.size();                             // returns 1
     * stats.hitCount();                         // returns 1
     * stats.missCount();                        // returns 1
     * stats.dataSize();                         // returns 100 (serialized bytes)
     * stats.occupiedMemory();                   // returns 128 (the 100 bytes rounded up to a 64-byte multiple)
     * }</pre>
     *
     * @return the statistics snapshot; never {@code null}
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if an accumulated counter has overflowed into a negative
     *         value, or an overflowed disk-timing accumulator produces invalid timing statistics
     */
    public OffHeapCacheStats stats() throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        final long hits = hitCount.sum();
        final long misses = missCount.sum();

        // Capacity reports the maximum number of MIN_BLOCK_SIZE slots that fit in the region
        // (clamped to Integer.MAX_VALUE for very large caches) - an upper bound on entry count.
        final int capacity = (int) Math.min(capacityInBytes / MIN_BLOCK_SIZE, Integer.MAX_VALUE);

        final long memEntries = Math.max(0L, sizeInMemory.get());
        final long diskEntries = Math.max(0L, sizeOnDisk.get());
        final int currentSize = saturatedEntryCount(memEntries, diskEntries);
        final long memData = Math.max(0L, dataSizeInMemory.get());
        final long diskData = Math.max(0L, dataSizeOnDisk.get());
        final long totalData = memData > Long.MAX_VALUE - diskData ? Long.MAX_VALUE : memData + diskData;
        final long gets = hits >= 0L && misses >= 0L && hits > Long.MAX_VALUE - misses ? Long.MAX_VALUE : hits + misses;

        return new OffHeapCacheStats(capacity, currentSize, diskEntries, putCount.sum(), putCountToDisk.sum(), gets, hits, hitCountFromDisk.sum(), misses,
                evictionCount.get(), evictionCountFromDisk.get(), capacityInBytes, Math.max(0L, totalOccupiedMemorySize.get()), totalData, diskData,
                writeToDiskTimes.snapshot(), readFromDiskTimes.snapshot(), SEGMENT_SIZE, snapshotOccupiedSlots());
    }

    // -------------------------------------------------------------------------- entry lifecycle

    /**
     * Single accounting site for an entry entering the cache. Called only inside the map's
     * per-key compute before the entry is returned as the new mapping (if retiring a prior
     * entry or linking the node subsequently fails, {@link #discardIfUnlinked} reverses it).
     * Package-private so tests can simulate post-allocation failures without mutating final fields.
     */
    void install(final Entry<V> entry) {
        // A rejected put must not permanently enable full-map expiry sweeps.
        // Publish the flag before the map makes the first expiring entry visible.
        if (!hasExpiringEntries && entry.hasExpiration()) {
            hasExpiringEntries = true;
        }

        if (entry.isMemory()) {
            totalOccupiedMemorySize.addAndGet(occupiedMemoryOf(entry.size));
            dataSizeInMemory.addAndGet(entry.size);
            sizeInMemory.incrementAndGet();
        } else {
            dataSizeOnDisk.addAndGet(entry.size);
            sizeOnDisk.incrementAndGet();
        }
    }

    /**
     * Single accounting-and-release site for an entry leaving the cache. Marks the entry freed
     * under its exclusive write hold (excluding in-flight readers), releases its memory slots or
     * disk bytes, and reverses the counters that {@link #install(Entry)} updated.
     *
     * <p>On an exception from the store's {@code remove}, the entry is freed anyway. Unless
     * closing, the cache records the key for retry before releasing the bin lock. The caller
     * reports warnings with {@link #finishCleanup} after the map update completes.
     * An {@link Error} from the store propagates and leaves the entry live, with its
     * counters untouched. Callers free inside a map {@code compute}, which the Error aborts, so the
     * entry is still mapped and must stay readable and removable by a later attempt. (The
     * exceptions: {@link #close()} clears the map regardless, and {@link #discardIfUnlinked}
     * frees an entry the map failed to link without removing store bytes.)
     *
     * <p>A memory entry is different: it is marked freed before its slots are released, so it is
     * never read again even if a release fails part-way. Releases are best-effort (a slot whose
     * release throws stays allocated; the others are still released), and the counters are reversed
     * regardless, so {@code size()} and the memory gauges stay correct. The release failure is then
     * rethrown. A replacing put (to memory or to disk) catches it, completes the replacement,
     * and rethrows it after its compute. Any other caller's compute (a remove, an expiry or eviction,
     * {@code clear()}) aborts and leaves the freed entry mapped, but every path treats a freed entry
     * as absent, and the next {@code remove}, {@code clear()}, or same-key put drops the mapping (its
     * {@code free} is then a no-op). Until then the key still appears in {@code keySet()}.
     *
     * @param cleanup receives the result of removing a disk entry's bytes, or {@code null}
     *                when no store removal is needed (e.g. the bytes have been overwritten)
     */
    private void free(final K key, final Entry<V> entry, final FreeCause cause, final CleanupState cleanup) {
        Throwable slotReleaseFailure = null;

        synchronized (entry) {
            entry.lockWrite();
            try {
                if (entry.freed) {
                    return;
                }

                if (entry.isMemory()) {
                    // Marked before the release: the slots go back to the allocator here, so the entry
                    // must never be read again, even if releasing them fails part-way.
                    entry.freed = true;

                    try {
                        releaseSlots(entry);
                    } catch (final Throwable e) {
                        // Once marked freed, the entry is skipped by every later free(), so the
                        // accounting below must still run or size() and the memory gauges stay inflated
                        // forever. Rethrown after it.
                        slotReleaseFailure = e;
                    }
                } else {
                    if (cleanup != null) {
                        // Close remembers interrupts across the entire sweep. During ordinary
                        // removals a store can consume the caller's interrupt while waiting for I/O.
                        final boolean interrupted = Thread.currentThread().isInterrupted() && !closed;
                        try {
                            offHeapStore.remove(key);
                        } catch (final Exception e) {
                            // Do not restore an InterruptedException here. The interrupt would fail every
                            // later removal of the same clear() or sweep in a store that uses interruptible
                            // I/O. queueRemovalWarnings() carries it to the end of the operation.
                            cleanup.storeRemovalFailure = e;
                        } finally {
                            if (interrupted && !Thread.currentThread().isInterrupted()) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }

                    // Marked only after the store call returns. An Error from it aborts the caller's
                    // compute, which keeps this entry mapped; marking it first would strand a freed
                    // entry in the map, invisible to reads and skipped by every later sweep.
                    entry.freed = true;
                }
            } finally {
                entry.unlockWrite();
            }
        }

        recordFreeAccounting(entry, cause);

        if (slotReleaseFailure != null) {
            rethrowUnchecked(slotReleaseFailure);
        }

        if (cleanup != null && cleanup.storeRemovalFailure != null && !closed) {
            cleanup.orphanCountForWarning = recordOrphanedStoreKeyAfter(key, cleanup.storeRemovalFailure);
        }
    }

    // A compute can fail after retiring the old entry, for example when treeifying
    // its bin. Preserve both the map failure and any warnings recorded by free().
    private void finishCleanupAfterFailure(final CleanupState cleanup, final Throwable failure) {
        if (cleanup != null) {
            CacheCleanup.suppressOnce(failure, cleanup.deferredFailure);
            if (cleanup.orphanCountForWarning != 0 || cleanup.storeRemovalFailure != null) {
                // A capturing lambda can fail to allocate before CacheCleanup.collect even
                // starts. Protect the entire warning path while retaining the original failure.
                try {
                    queueRemovalWarnings(cleanup);
                } catch (final Throwable diagnostic) {
                    if (diagnostic instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    CacheCleanup.suppressOnce(failure, diagnostic);
                }
            }
        }
    }

    private void finishCleanup(final CleanupState cleanup) {
        if (cleanup != null) {
            if (cleanup.deferredFailure != null) {
                finishCleanupAfterFailure(cleanup, cleanup.deferredFailure);
                rethrowUnchecked(cleanup.deferredFailure);
            }
            queueRemovalWarnings(cleanup);
        }
    }

    /**
     * Queues the warnings of one removal. The queued warning also restores the caller's interrupt
     * status if the store threw an {@link InterruptedException}, but only when it is delivered after
     * the outermost operation, so the remaining removals of a {@link #clear()} or sweep are unaffected.
     */
    private void queueRemovalWarnings(final CleanupState cleanup) {
        final Exception removalFailure = cleanup.storeRemovalFailure;
        try {
            // A failed disk overwrite can record an orphan while attaching the removal
            // failure directly to the write failure, leaving no separate exception to log.
            warnOrphanedStoreKeys(cleanup.orphanCountForWarning);
            if (removalFailure != null) {
                deferWarning("Failed to remove the backing bytes of an off-heap cache entry from the OffHeapStore", removalFailure);
            }
        } catch (final Throwable e) {
            // Without its warning (e.g. after an OOM queueing it) nothing else carries the
            // interrupt, so restore it now. A close() tracks interrupts across all of its steps.
            if (removalFailure instanceof InterruptedException && !closed) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }
    }

    /**
     * Reverses the live gauges updated by {@link #install(Entry)} and increments eviction counters.
     * Allocation-free ({@link AtomicLong}), so freeing can never fail on counter growth or mask a
     * slot-release failure. Package-private so concurrency tests can pause right after retirement.
     */
    void recordFreeAccounting(final Entry<V> entry, final FreeCause cause) {
        if (entry.isMemory()) {
            totalOccupiedMemorySize.addAndGet(-occupiedMemoryOf(entry.size));
            dataSizeInMemory.addAndGet(-entry.size);
            sizeInMemory.decrementAndGet();
        } else {
            dataSizeOnDisk.addAndGet(-entry.size);
            sizeOnDisk.decrementAndGet();
        }

        if (cause == FreeCause.EXPIRED || cause == FreeCause.EVICTED) {
            evictionCount.incrementAndGet();

            if (!entry.isMemory()) {
                evictionCountFromDisk.incrementAndGet();
            }
        }
    }

    /**
     * Atomically removes the mapping if it still points at {@code entry}, freeing it inside the
     * map's per-key compute so the entry's store-byte removal is serialized (by the bin lock)
     * with any concurrent same-key disk write. Expiration candidates are checked again under the
     * entry's exclusive write hold, after any preceding read has had a chance to refresh its idle timestamp.
     *
     * @return the mapping that survived expiry cleanup, including a promotion or replacement
     *         published while this operation waited for the bin lock, or {@code null} otherwise
     */
    private Entry<V> removeIfCurrent(final K key, final Entry<V> entry, final FreeCause cause) {
        // A null store read already confirmed absence. Another I/O could fail and retain a spurious orphan key.
        final CleanupState cleanup = entry.isMemory() || cause == FreeCause.STORE_MISS ? null : new CleanupState();
        final Entry<V> remaining;
        try {
            remaining = entries.computeIfPresent(key, (k, current) -> {
                if (current != entry) {
                    return current;
                }

                synchronized (entry) {
                    entry.lockWrite();
                    try {
                        // An in-flight read may refresh idle time after a sweep or another reader selected
                        // this entry but before this call acquired its write hold. Retire only a still-expired entry.
                        if (cause == FreeCause.EXPIRED && !entry.isExpired()) {
                            return current;
                        }

                        free(k, entry, cause, cleanup);
                        return null;
                    } finally {
                        entry.unlockWrite();
                    }
                }
            });
        } catch (final Throwable e) {
            finishCleanupAfterFailure(cleanup, e);
            throw e;
        }

        finishCleanup(cleanup);

        // The old entry may have expired again after replacement. Only the mapping
        // observed under the bin lock can tell the reader whether to retry.
        return cause == FreeCause.EXPIRED ? remaining : null;
    }

    /**
     * Evicts {@code entry} if its key still maps to it and neither its access count nor its access
     * time has changed since the vacate pass's snapshot. Every read touches the entry under its
     * shared read hold, incrementing the count (until it saturates) and refreshing the time, so a read
     * that completed before this removal takes the write hold spares the entry.
     *
     * @param snapshotTimeKey the snapshot's access time as packed: {@code (time - oldest) >>> timeShift}
     */
    private void evictIfUntouched(final K key, final Entry<V> entry, final int snapshotAccessCount, final long snapshotTimeKey, final long oldest,
            final int timeShift) {
        entries.computeIfPresent(key, (k, current) -> {
            if (current != entry) {
                return current;
            }

            synchronized (entry) {
                entry.lockWrite();
                try {
                    final ActivityPrint activity = entry.activityPrint;

                    if (activity.getAccessCount() != snapshotAccessCount || (activity.getLastAccessTime() - oldest) >>> timeShift != snapshotTimeKey) {
                        return current;
                    }

                    free(k, entry, FreeCause.EVICTED, null); // Only memory entries are eviction candidates.
                    return null;
                } finally {
                    entry.unlockWrite();
                }
            }
        });
    }

    /**
     * Cleans up after a put's {@code compute} failed once its remapping function had installed
     * {@code entry}. The map can fail after the function returns: treeifying an overlong bin
     * (which calls the keys' {@code compareTo}) or resizing runs once the entry is linked, while a
     * failed node allocation or tree insertion leaves it unlinked. A linked entry stays: releasing
     * its slots would let the next allocation overwrite them under a live mapping. An unlinked one
     * is unreachable, so it is freed here, outside any compute; the identity scan never touches
     * the key. An entry already marked freed was linked and has since been retired by a same-key
     * mutation, which also handled its slots or store bytes: only this method frees an unlinked entry.
     *
     * <p>A disk entry's store bytes were written under {@code key} before the failure and are
     * removed by {@link #removeStoreBytesIfUnowned}. That compute can fail the same way (a key
     * whose {@code compareTo} answers inconsistently, or a bin reshaped in between), and the
     * store's {@code remove} can throw; the caller then keeps the failure as suppressed, and the
     * key is recorded so that {@link #clear()} retries the removal and {@link #close()} completes
     * it. Until then the bytes are unreachable through this cache.
     *
     * @return {@code true} if the map linked the entry (it is still mapped, or was retired since),
     *         so the put stored its value despite the failure
     */
    private boolean discardIfUnlinked(final K key, final Entry<V> entry) {
        // A retirer sets freed before it unlinks the node, so a scan that misses a retired entry
        // still observes the flag.
        if (entries.containsValue(entry) || entry.freed) {
            return true;
        }

        free(key, entry, FreeCause.REMOVED, null);

        if (entry.isMemory()) {
            // Reclaim any segment emptied by discarding this never-published memory entry so a
            // failed compute cannot leave a segment dedicated to an unused size class.
            reclaimEmptySegments();
        } else {
            removeStoreBytesAfterFailedPut(key);
        }

        return false;
    }

    /** A failed put's cleanup runs its own compute, so any warning here is already outside the bin lock. */
    private void removeStoreBytesAfterFailedPut(final K key) {
        try {
            removeStoreBytesIfUnowned(key);
        } catch (final Throwable e) {
            warnOrphanedStoreKeys(recordOrphanedStoreKeyAfter(key, e));
            throw e;
        }
    }

    /**
     * Removes the store bytes held under {@code key} unless a live disk mapping owns them. Runs inside
     * the key's own compute, like every other byte removal, so it cannot clobber bytes that a
     * concurrent same-key disk put has written; a live disk mapping owns whatever the store holds
     * for the key, so only an unmapped, memory-mapped, or already-freed key loses its bytes.
     */
    private void removeStoreBytesIfUnowned(final K key) {
        entries.compute(key, (k, current) -> {
            if (current == null || current.isMemory() || current.freed) {
                // Unlike free(), a store failure propagates so the caller can re-record this key.
                // The compute leaves the mapping unchanged either way.
                offHeapStore.remove(k);
            }

            return current;
        });
    }

    /**
     * Records a key for a later removal of its orphaned store bytes, deduplicated by identity.
     * Returns the count to warn about after leaving the map computation, or zero below the next threshold.
     */
    private int recordOrphanedStoreKey(final K key) {
        synchronized (orphanedStoreKeysLock) {
            if (!orphanedStoreKeys.add(key) || orphanedStoreKeys.size() < orphanedStoreKeysWarnAt) {
                return 0;
            }

            orphanedStoreKeysWarnAt = orphanedStoreKeysWarnAt > Integer.MAX_VALUE / 2 ? Integer.MAX_VALUE : orphanedStoreKeysWarnAt * 2;
            return orphanedStoreKeys.size();
        }
    }

    private void warnOrphanedStoreKeys(final int recorded) {
        if (recorded != 0) {
            deferWarning(recorded + " off-heap cache keys have orphaned OffHeapStore bytes awaiting removal by clear() or close(); a key type whose "
                    + "hashCode, equals, or compareTo keeps failing, or a failing OffHeapStore.remove, is retaining them", null);
        }
    }

    private enum WarningContext {
        OPERATION, CLOSE, BACKGROUND
    }

    private static final class CleanupWarning {
        final Throwable cause;
        int count;
        boolean interrupted;

        CleanupWarning(final Throwable cause) {
            this.cause = cause;
        }
    }

    /**
     * Queues a warning for {@link #reportCleanupWarnings}. Every caller holds a lifecycle hold, and
     * whoever releases a thread's outermost hold then delivers what the thread has queued.
     */
    private void deferWarning(final String message, final Throwable cause) {
        // A failing store can reject every entry during clear, maintenance or close. Retain
        // just the first cause and a count for each message, in order of first occurrence.
        Map<String, CleanupWarning> warnings = cleanupWarnings.get();
        if (warnings == null) {
            warnings = new LinkedHashMap<>();
            cleanupWarnings.set(warnings);
            pendingWarningBatches.incrementAndGet();
        }
        final CleanupWarning warning = warnings.computeIfAbsent(message, _ -> new CleanupWarning(cause));
        warning.count++;
        warning.interrupted |= cause instanceof InterruptedException;
    }

    private void reportCleanupWarnings(final Throwable primary, final WarningContext context) {
        // A queued close blocks new readers. An appender waiting for one of those readers
        // would deadlock even outside map.compute if we still held a lifecycle read lock.
        if (pendingWarningBatches.get() == 0 || lifecycleLock.getReadHoldCount() != 0 || lifecycleLock.isWriteLockedByCurrentThread()) {
            return;
        }

        // Detach before calling the logger so reentrant operations get their own batch.
        final Map<String, CleanupWarning> warnings = cleanupWarnings.get();
        cleanupWarnings.remove();
        if (warnings == null) {
            return; // Another thread owns the pending batch.
        }
        pendingWarningBatches.decrementAndGet();
        Throwable failure = primary;
        for (final Map.Entry<String, CleanupWarning> entry : warnings.entrySet()) {
            final CleanupWarning warning = entry.getValue();
            try {
                logCleanupWarning(entry.getKey(), warning);
            } catch (final Throwable diagnostic) {
                // Nested calls may catch their own failures. Only the outermost caller
                // knows which failure will escape and whether this is a background pass.
                if (failure != null || context == WarningContext.CLOSE || (context == WarningContext.OPERATION && diagnostic instanceof Error)) {
                    try {
                        failure = mergeFailure(failure, diagnostic);
                    } catch (final OutOfMemoryError ignored) {
                        // Suppression may allocate after the lock has been released. Keep the original
                        // failure and continue delivering any remaining warnings, as in CloseFailures.
                    }
                }
            }
        }
        if (primary == null && failure != null) {
            rethrowUnchecked(failure);
        }
    }

    private void logCleanupWarning(final String message, final CleanupWarning warning) {
        boolean interrupted = warning.interrupted || Thread.currentThread().isInterrupted();
        try {
            if (KRYO_FALLBACK_WARNING.equals(message)) {
                // Class loading and the log appender can both call back into the cache.
                KryoFallback.warnIfInstalled();
                return;
            }
            final String text = warning.count == 1 ? message : message + " (" + warning.count + " occurrences)";
            if (warning.cause == null) {
                logger.warn(text);
            } else {
                logger.warn(text, warning.cause);
            }
        } catch (final Throwable diagnostic) {
            interrupted |= diagnostic instanceof InterruptedException;
            throw diagnostic;
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Records {@code key} after removing its store bytes failed. A failure to record the key
     * (e.g. an {@link OutOfMemoryError} growing the set) is attached to {@code removalFailure}
     * as suppressed so the caller can log or propagate both failures.
     */
    private int recordOrphanedStoreKeyAfter(final K key, final Throwable removalFailure) {
        try {
            return recordOrphanedStoreKey(key);
        } catch (final Throwable recordFailure) {
            CacheCleanup.suppressOnce(removalFailure, recordFailure);
            return 0;
        }
    }

    private Error discardReownedStoreKeys(final List<K> keys) {
        Error first = null;
        for (int i = keys.size() - 1; i >= 0; i--) {
            final Entry<V> owner;
            try {
                owner = entries.get(keys.get(i));
            } catch (final Throwable e) {
                // A comparison may fail in a tree bin until the sweep empties it. Keep this key
                // for the guarded retry and defer any Error until all cleanup steps have run.
                if (e instanceof final Error error && first == null) {
                    first = error;
                } else if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                continue;
            }
            if (owner != null && !owner.isMemory() && !owner.freed) {
                // The drained identity set has no ordering. Swap in an already checked key
                // to keep the scan linear without allocating another buffer during cleanup.
                keys.set(i, keys.getLast());
                keys.removeLast();
            }
        }
        return first;
    }

    private List<K> drainOrphanedStoreKeysForRetry() {
        synchronized (orphanedStoreKeysLock) {
            if (orphanedStoreKeys.isEmpty()) {
                return Collections.emptyList();
            }
            final List<K> keys = new ArrayList<>(orphanedStoreKeys);
            orphanedStoreKeys.clear();
            orphanRetriesInProgress++;
            return keys;
        }
    }

    private void restoreUnretriedOrphanedStoreKeys(final List<K> keys) {
        synchronized (orphanedStoreKeysLock) {
            orphanRetriesInProgress--;
            for (int i = 0; i < keys.size(); i++) {
                try {
                    orphanedStoreKeys.add(keys.get(i));
                } catch (final Throwable ignored) {
                    // Best-effort preservation under severe memory exhaustion.
                }
            }
        }
    }

    /**
     * Retries the guarded removal for every previously drained orphaned key. A key that fails again stays recorded.
     * Failures other than the first {@link Error} are reported by one summary warning per call, so
     * a set of persistently failing keys does not log a line per key on every clear(); the first
     * Error is rethrown once every key has been tried. A failure to re-record a key (e.g. an
     * {@link OutOfMemoryError} growing the set) aborts the retry instead, re-inserts that key and the
     * unprocessed ones best-effort, and is thrown carrying that key's removal failure plus the first
     * earlier {@link Error} and the first earlier other removal failure, if any, as suppressed. As in
     * the summary warning, later removal failures are not kept, so a large set of failing keys cannot
     * pile thousands of suppressed exceptions onto a failure that is likely an OutOfMemoryError.
     * The high-water warning mark restarts only once the set is empty: re-recording keys that keep
     * failing must not repeat its warnings.
     */
    private void retryOrphanedStoreKeys(final List<K> keys) {
        Error error = null;
        Throwable firstFailure = null;
        int failedCount = 0;
        int index = 0;
        boolean interrupted = false;

        try {
            while (index < keys.size()) {
                final K key = keys.get(index);
                // A previous store call may have signalled an interrupt without throwing.
                interrupted |= Thread.currentThread().isInterrupted();
                try {
                    removeStoreBytesIfUnowned(key);
                } catch (final Throwable e) {
                    interrupted |= e instanceof InterruptedException;
                    try {
                        warnOrphanedStoreKeys(recordOrphanedStoreKey(key));
                    } catch (final Throwable recordFailure) {
                        // The bookkeeping failure aborts the retry (the finally re-inserts this key and
                        // the unprocessed ones). So that it does not reach the caller alone, it carries
                        // this key's removal failure and the first earlier Error and other failure
                        // (bounded, like the summary warning) as suppressed.
                        CacheCleanup.suppressOnce(recordFailure, e);
                        CacheCleanup.suppressOnce(recordFailure, error);
                        CacheCleanup.suppressOnce(recordFailure, firstFailure);
                        throw recordFailure;
                    }

                    failedCount++;

                    if (e instanceof final Error err && error == null) {
                        error = err;
                    } else if (firstFailure == null && e != error) {
                        // Distinct from error: a store that rethrows one Error instance must not fill
                        // both slots with it and so lose the first distinct failure.
                        firstFailure = e;
                    }
                }
                index++;
            }
        } finally {
            synchronized (orphanedStoreKeysLock) {
                orphanRetriesInProgress--;

                // Re-insert any keys not yet processed if re-recording threw mid-loop (e.g. OutOfMemoryError).
                for (int i = index; i < keys.size(); i++) {
                    try {
                        orphanedStoreKeys.add(keys.get(i));
                    } catch (final Throwable ignored) {
                        // Best-effort preservation under severe memory exhaustion.
                    }
                }

                if (index == keys.size() && orphanRetriesInProgress == 0 && orphanedStoreKeys.isEmpty()
                        && orphanedStoreKeysWarnAt > ORPHANED_STORE_KEYS_WARN_THRESHOLD) {
                    // IdentityHashMap.clear() retains its table. Release a large table only after
                    // full recovery so repeated failed retries can reuse it, and never let an OOM
                    // here mask the retry outcome.
                    try {
                        orphanedStoreKeys = Collections.newSetFromMap(new IdentityHashMap<>(1));
                        orphanedStoreKeysWarnAt = ORPHANED_STORE_KEYS_WARN_THRESHOLD;
                    } catch (final OutOfMemoryError ignored) {
                        // Keep the existing empty set; a subsequent clear() can shrink it later.
                    }
                }
            }

            // A later interrupted retry may not be the cause retained for the summary.
            // Restore the signal after trying every key, even if bookkeeping failed.
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }

        if (firstFailure != null) {
            deferWarning(
                    failedCount + " of " + keys.size()
                            + " off-heap cache keys with orphaned OffHeapStore bytes could not be removed; retrying on the next clear() or close()",
                    firstFailure);
        }

        if (error != null) {
            throw error;
        }
    }

    /**
     * Removes every recorded key's store bytes directly. Safe without a per-key compute only here:
     * close() holds the lifecycle write lock, so no operation runs concurrently, and every mapping
     * has already been released, so no entry can own the bytes. Store failures other than an
     * {@link Error} are logged, as in {@code free}. A failure on one key never skips the others.
     */
    private void removeOrphanedStoreBytesOnClose(final CloseFailures failures) {
        // With exclusive lifecycle ownership there are no more writers. Detach the set
        // without allocating a second copy of every key during shutdown.
        final Set<K> keys;
        synchronized (orphanedStoreKeysLock) {
            keys = orphanedStoreKeys;
            orphanedStoreKeys = Collections.emptySet();
        }

        for (final K key : keys) {
            failures.rememberInterrupt();
            try {
                try {
                    offHeapStore.remove(key);
                } catch (final Exception e) {
                    // Record an undeclared InterruptedException before deferWarning allocates so an
                    // OOM queueing the warning cannot silently lose the interrupt signal.
                    failures.rememberInterrupt(e);
                    deferWarning("Failed to remove orphaned backing bytes of an off-heap cache key from the OffHeapStore", e);
                }
            } catch (final Throwable e) {
                failures.record(e);
            }
        }
    }

    /**
     * Removes one key or walks the index for a clear. Each call owns its own instance.
     * The sequential forEach lets a clear reuse the compute callback and store bookkeeping
     * across keys without allocating either object per entry.
     */
    private final class MappingRemoval implements BiConsumer<K, Entry<V>>, BiFunction<K, Entry<V>, Entry<V>> {
        private final CleanupState cleanup = offHeapStore == null ? null : new CleanupState();
        private Entry<V> observed;

        @Override
        public void accept(final K key, final Entry<V> entry) {
            observed = entry;
            if (cleanup != null) {
                cleanup.storeRemovalFailure = null;
                cleanup.orphanCountForWarning = 0;
            }

            try {
                entries.computeIfPresent(key, this);
            } catch (final Throwable e) {
                finishCleanupAfterFailure(cleanup, e);
                throw e;
            }
            finishCleanup(cleanup);
        }

        @Override
        public Entry<V> apply(final K key, final Entry<V> current) {
            // A clear follows a promotion, which keeps the activity record, but skips
            // newer puts. A direct remove supplies no observed entry and always proceeds.
            if (observed != null && current.activityPrint != observed.activityPrint) {
                return current;
            }

            // Free under the key's compute so cleanup cannot delete a later disk write.
            free(key, current, FreeCause.REMOVED, cleanup);
            return null;
        }
    }

    /**
     * Releases disk-backed entries under the exclusive lifecycle lock. The following cleanup step
     * detaches the index even when a removal fails. Memory entries need no individual slot releases
     * because {@link #deallocate()} frees the entire region. Skip the scan for memory-only caches.
     */
    private void removeAllEntriesOnClose(final CloseFailures failures) {
        if (offHeapStore == null) {
            return;
        }

        // Traverse map nodes directly. An entrySet iterator would allocate a Map.Entry for every
        // mapping on shutdown, even for the memory entries that require no store call.
        final CleanupState cleanup = new CleanupState();
        entries.forEach((key, entry) -> {
            if (entry.isMemory()) {
                entry.markFreedOnClose();
            } else {
                failures.rememberInterrupt();
                try {
                    cleanup.storeRemovalFailure = null;
                    free(key, entry, FreeCause.REMOVED, cleanup);
                    // Record an undeclared InterruptedException before finishCleanup allocates a
                    // warning entry, since free() defers interrupt restoration during close().
                    failures.rememberInterrupt(cleanup.storeRemovalFailure);
                    finishCleanup(cleanup);
                } catch (final Throwable failure) {
                    failures.record(failure);
                }
            }
        });
    }

    /**
     * Removes and frees every expired entry. An entry whose removal fails (a throwing key method, or
     * an {@link Error} from the store's {@code remove}) stays in place for the next pass; the sweep
     * goes on with the remaining entries and reports such failures by one summary warning.
     *
     * @param memoryOnly {@code true} for the vacate pass, which sweeps only memory-resident entries:
     *                   removing a disk-backed entry frees no native memory, and its store
     *                   {@code remove} (disk I/O) would only delay the eviction that relieves the
     *                   pressure. The periodic maintenance pass passes {@code false}.
     * @return the number of expired entries this sweep found freed (by it or a concurrent removal)
     */
    private int sweepExpiredEntries(final boolean memoryOnly) {
        if (!hasExpiringEntries) {
            return 0;
        }

        // ConcurrentHashMap.forEach traverses its nodes directly. An entrySet iterator creates
        // a Map.Entry for every key on every pass, even when nothing has expired.
        final class Sweep implements BiConsumer<K, Entry<V>> {
            Throwable firstFailure;
            int failedCount;
            int sweptCount;

            @Override
            public void accept(final K key, final Entry<V> entry) {
                if (entry.freed || (memoryOnly && !entry.isMemory()) || !entry.isExpired()) {
                    return;
                }

                try {
                    removeIfCurrent(key, entry, FreeCause.EXPIRED);

                    if (entry.freed) {
                        sweptCount++;
                    }
                } catch (final Throwable e) {
                    // Throwable, as in runMaintenance. Stopping here would let one entry that keeps
                    // failing keep every entry after it (in the map's stable iteration order) from
                    // ever being swept, and skip this pass's segment reclamation as well.
                    failedCount++;

                    if (firstFailure == null) {
                        firstFailure = e;
                    }
                }
            }
        }

        final Sweep sweep = new Sweep();
        entries.forEach(sweep);
        if (sweep.firstFailure != null) {
            // The vacate pass sweeps too, and a cache with evictDelay <= 0 has no maintenance pass.
            warnBackgroundFailure(sweep.failedCount + " expired off-heap cache entries could not be removed; a later maintenance or vacate pass, or a read of"
                    + " the key, will retry", sweep.firstFailure);
        }

        return sweep.sweptCount;
    }

    // ---------------------------------------------------------------------------------- vacate

    /** A store can throw the same exception for every spill while the executor rejects each attempt anew. */
    private void vacateAfterStoreFailure(final Throwable storeFailure) {
        final Throwable schedulingFailure = CacheCleanup.collect(null, this::vacate);
        if (schedulingFailure == null || schedulingFailure == storeFailure) {
            return;
        }

        // Keep one diagnostic per failure type on the shared exception. Always try submission
        // first so a recovered executor can reclaim memory on the very next spill.
        synchronized (storeFailure) {
            for (final Throwable recorded : storeFailure.getSuppressed()) {
                if (recorded.getClass() == schedulingFailure.getClass()) {
                    return;
                }
            }
            storeFailure.addSuppressed(schedulingFailure);
        }
    }

    /**
     * Schedules an asynchronous vacate pass that first removes the expired memory-resident entries,
     * then evicts least-recently-accessed memory-resident entries until about {@code vacatingFactor}
     * of those present when the pass started are gone (the expired ones count toward that share), and
     * reclaims the now-empty segments. Debounced (a pass that finished within the last 3 s suppresses a new one) and single-flight
     * (at most one pass runs at a time). The pass holds the lifecycle read lock, so
     * {@link #close()} waits for it.
     *
     * @throws IllegalStateException if the shared async executor has been shut down before a vacate task is submitted
     * @throws RejectedExecutionException if the executor rejects submission of the vacate task
     */
    private void vacate() throws IllegalStateException, RejectedExecutionException {
        if (vacateClockNanos() - lastVacateFinishedNanos < VACATE_DEBOUNCE_NANOS || !vacating.compareAndSet(false, true)) {
            return;
        }

        // Re-check after winning the gate: another pass may have just updated
        // lastVacateFinishedNanos and released the gate while this thread was preempted.
        if (vacateClockNanos() - lastVacateFinishedNanos < VACATE_DEBOUNCE_NANOS) {
            vacating.set(false);
            return;
        }

        try {
            asyncExecutor.execute(() -> {
                try {
                    runBackgroundPass(true);
                } finally {
                    lastVacateFinishedNanos = vacateClockNanos();
                    vacating.set(false);
                }
            });
        } catch (final Throwable e) {
            // The task could not be submitted; release the gate so a later put can retry.
            vacating.set(false);
            throw e;
        }
    }

    /**
     * The monotonic clock behind the vacate debounce; always {@link System#nanoTime()} in production.
     * Package-private and overridable only so tests can deterministically reproduce a pass finishing
     * between {@link #vacate()}'s debounce check and its gate acquisition.
     */
    long vacateClockNanos() {
        return System.nanoTime();
    }

    /**
     * Collects a snapshot with ConcurrentHashMap.forEach. An entrySet iterator allocates a
     * Map.Entry per mapping, including every disk entry skipped under memory pressure.
     */
    private static final class EvictionCandidates<K, V> implements BiConsumer<K, Entry<V>> {
        Object[] keys;
        Object[] entries;
        int[] accessCounts;
        long[] packed;
        long oldest = Long.MAX_VALUE;
        long newest = Long.MIN_VALUE;
        int count;

        EvictionCandidates(final int capacity) {
            keys = new Object[capacity];
            entries = new Object[capacity];
            accessCounts = new int[capacity];
            packed = new long[capacity];
        }

        @Override
        public void accept(final K key, final Entry<V> entry) {
            if (!entry.isMemory() || entry.freed || count == MAX_CANDIDATE_ARRAY_LENGTH) {
                return;
            }

            if (count == keys.length) {
                final int capacity = newCandidateArrayLength(count);
                keys = Arrays.copyOf(keys, capacity);
                entries = Arrays.copyOf(entries, capacity);
                accessCounts = Arrays.copyOf(accessCounts, capacity);
                packed = Arrays.copyOf(packed, capacity);
            }

            // Sampling count first ensures a concurrent read can only spare the entry.
            accessCounts[count] = entry.activityPrint.getAccessCount();
            final long accessTime = entry.activityPrint.getLastAccessTime();
            packed[count] = accessTime;
            oldest = Math.min(oldest, accessTime);
            newest = Math.max(newest, accessTime);
            keys[count] = key;
            entries[count] = entry;
            count++;
        }
    }

    /** Returns the current memory-resident entry count; package-private so eviction tests can pause at sampling. */
    long memoryEntryCount() {
        return sizeInMemory.get();
    }

    /**
     * Evicts least-recently-accessed memory-resident entries until, together with the
     * {@code alreadyFreed} expired entries the pass's sweep removed, about {@code vacatingFactor} of
     * the memory-resident entries present before that sweep are gone. The share counts what the sweep
     * freed: taken from the entries left after the sweep instead, a sweep that fell just short of the
     * target would still be followed by the eviction of a full share of live entries. Disk-backed
     * entries are not candidates: evicting them frees no native memory, which is the only pressure a
     * vacate exists to relieve.
     *
     * <p>If the sweep has already met the target estimated from the counters, no snapshot is needed.
     * Otherwise the pass snapshots every candidate, recording its key, entry, access count, and access time
     * (as an offset from the oldest one) packed with its snapshot index into one {@code long}, about
     * 20 bytes per candidate and no per-candidate object, which matters because the pass runs when
     * memory is short. The offset keeps millisecond precision unless the candidates' time span and
     * count together exceed 63 bits, when it is coarsened just enough, never clamped. Selecting the
     * target number of smallest packed values picks the least recently accessed candidates, ties
     * broken by snapshot order, so exactly the target is chosen. A victim is evicted only if, under
     * the map bin lock and the entry's exclusive write hold, its key still maps to the same entry and neither its access count nor its access
     * time has changed: an entry read since the snapshot, up to the moment its removal takes effect,
     * is spared (only a read in the same time bucket of an entry whose count has saturated at
     * {@link Integer#MAX_VALUE} goes unseen), and an entry written or promoted after the snapshot is
     * never a victim. Spared victims are not replaced, so the pass may evict a little less than the
     * target.
     * A victim whose removal fails (a throwing key method) is skipped, so the other victims are still
     * evicted; such failures are reported by one summary warning.
     */
    @SuppressWarnings("unchecked")
    private void evictLeastRecentlyAccessed(final int alreadyFreed) {
        // Read the dedicated in-memory entry gauge directly so concurrent disk-tier puts or
        // cleanups never skew the remaining estimate. Cap at the physical slot limit.
        final long remaining = Math.clamp(memoryEntryCount(), 0L, capacityInBytes / MIN_BLOCK_SIZE);
        if (alreadyFreed > 0 && alreadyFreed >= evictTargetCountOf((int) Math.min(Integer.MAX_VALUE, remaining + alreadyFreed))) {
            return; // Expiry already relieved the pressure. Avoid a second scan and four snapshot arrays.
        }

        final EvictionCandidates<K, V> snapshot = new EvictionCandidates<>((int) Math.clamp(remaining, 16L, MAX_CANDIDATE_ARRAY_LENGTH));
        entries.forEach(snapshot);

        final int candidateCount = snapshot.count;
        if (candidateCount == 0) {
            return;
        }

        final int evictTargetCount = evictTargetCountOf((int) Math.min(Integer.MAX_VALUE, (long) candidateCount + alreadyFreed)) - alreadyFreed;
        if (evictTargetCount <= 0) {
            return; // The sweep already freed the vacatingFactor share.
        }

        // Pack each time, as an offset from the oldest, above the index: the low indexBits hold the
        // index, and the offset is shifted right only if the span would not fit in the rest.
        final long[] packed = snapshot.packed;
        final long oldest = snapshot.oldest;
        final int indexBits = Math.max(1, Integer.SIZE - Integer.numberOfLeadingZeros(candidateCount - 1));
        final int spanBits = Long.SIZE - Long.numberOfLeadingZeros(snapshot.newest - oldest);
        final int timeShift = Math.max(0, spanBits - (Long.SIZE - 1 - indexBits));

        for (int i = 0; i < candidateCount; i++) {
            packed[i] = (packed[i] - oldest) >>> timeShift << indexBits | i;
        }

        final long indexMask = (1L << indexBits) - 1;
        final int victimCount = Math.min(evictTargetCount, candidateCount);

        if (victimCount < candidateCount) {
            // [0, victimCount) now holds the smallest packed values: the victims.
            selectSmallest(packed, candidateCount, victimCount);
        }

        int failedCount = 0;
        Throwable firstFailure = null;

        for (int i = 0; i < victimCount; i++) {
            final int index = (int) (packed[i] & indexMask);
            final long timeKey = packed[i] >>> indexBits;

            try {
                evictIfUntouched((K) snapshot.keys[index], (Entry<V>) snapshot.entries[index], snapshot.accessCounts[index], timeKey, oldest, timeShift);
            } catch (final Throwable e) {
                // Throwable, as in the vacate task. A victim that cannot be removed is never accessed
                // again (its lookups fail too), so it stays the least recently accessed entry: stopping
                // here would make every later pass fail at the same victim without freeing anything.
                failedCount++;

                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }

        if (firstFailure != null) {
            warnBackgroundFailure(
                    failedCount + " of " + victimCount
                            + " off-heap cache entries selected by the vacate pass could not be evicted; a later put under memory pressure will retry",
                    firstFailure);
        }
    }

    /**
     * Partitions {@code values[0, length)} so that {@code [0, k)} holds its {@code k} smallest values
     * and {@code values[k - 1]} is the {@code k}-th smallest. Quickselect with a median-of-three pivot
     * is expected O(N). Median-of-three has adversarial inputs on which every partition step barely
     * shrinks the range, for example access times forming two ascending runs (two loaders filling
     * two key ranges at once), which take O(N^2): 16 s for 100,000 candidates. Past a depth limit of
     * about 2 log2(N) partition steps the remaining range is therefore sorted instead (introselect),
     * bounding the worst case at O(N log N). Package-private for tests.
     */
    static void selectSmallest(final long[] values, final int length, final int k) {
        int left = 0;
        int right = length - 1;
        final int targetIndex = k - 1;
        int partitionsLeft = 2 * (Integer.SIZE - Integer.numberOfLeadingZeros(length));

        while (left < right) {
            if (partitionsLeft-- == 0) {
                Arrays.sort(values, left, right + 1);
                return;
            }

            final int mid = (left + right) >>> 1;
            // Median-of-three pivot selection avoids O(N^2) behavior on monotonic insertion-order timestamps.
            if (values[mid] < values[left]) {
                swap(values, left, mid);
            }
            if (values[right] < values[left]) {
                swap(values, left, right);
            }
            if (values[mid] < values[right]) {
                swap(values, mid, right);
            }

            final long pivot = values[right];
            int lt = left;
            int gt = right;
            int i = left;
            // 3-way Dutch National Flag partition keeps equal keys grouped cleanly if selectSmallest is
            // ever invoked with duplicate values (packed eviction keys are distinct via their low index bits).
            while (i <= gt) {
                final long value = values[i];
                if (value < pivot) {
                    swap(values, lt++, i++);
                } else if (value > pivot) {
                    swap(values, i, gt--);
                } else {
                    i++;
                }
            }

            if (targetIndex < lt) {
                right = lt - 1;
            } else if (targetIndex > gt) {
                left = gt + 1;
            } else {
                return;
            }
        }
    }

    /** The longest candidate array a vacate pass allocates (the usual VM array-length headroom). */
    private static final int MAX_CANDIDATE_ARRAY_LENGTH = Integer.MAX_VALUE - 8;

    /**
     * Grows a full candidate array by half, capped at {@link #MAX_CANDIDATE_ARRAY_LENGTH}. Computed in
     * {@code long}: in {@code int}, {@code length + (length >> 1)} wraps negative from 1,431,655,766 on.
     */
    static int newCandidateArrayLength(final int length) {
        return (int) Math.min(MAX_CANDIDATE_ARRAY_LENGTH, (long) length + (length >> 1) + 1L);
    }

    private static void swap(final long[] values, final int i, final int j) {
        final long tmp = values[i];
        values[i] = values[j];
        values[j] = tmp;
    }

    /**
     * The number of the given (positive) candidate count a vacate pass evicts: at least one, at
     * most all. The product is computed in {@code double}: in {@code float} arithmetic a count
     * above 2^24 can round UP (e.g. {@code (int) (16_777_219 * 1.0f) == 16_777_220}), which would
     * index past the candidate list.
     */
    private int evictTargetCountOf(final int candidateCount) {
        return Math.min(candidateCount, Math.max(1, (int) (candidateCount * (double) vacatingFactor)));
    }

    // -------------------------------------------------------------------------------- allocator

    /** Allocates a single slot of the given class without creating a {@code long[]} array. */
    private long allocateSingleSlot(final int slotSize) {
        synchronized (allocatorLock) {
            return allocateSlotLocked(slotSize);
        }
    }

    /**
     * Allocates the slots needed for a multi-chunk value of the given serialized size: one
     * {@code maxBlockSize} slot per full chunk plus a smaller-class slot for the final partial
     * chunk. Returns {@code null}, without reserving anything, when the region cannot currently
     * satisfy the request. If an allocation step throws, the slots already reserved are released and
     * segments made empty by that rollback are immediately returned to the free pool.
     */
    private long[] allocateSlots(final int size) {
        final int chunkCount = chunkCountOf(size);
        final int lastIndex = chunkCount - 1;
        final int lastSlotSize = slotSizeOfSingle(size - lastIndex * maxBlockSize);

        synchronized (allocatorLock) {
            // Decide before allocating the handle array: a doomed request would otherwise reserve and
            // then roll back every slot it can get, potentially millions, while holding the lock.
            if (!canAllocateSlotsLocked(chunkCount, lastSlotSize)) {
                return null;
            }

            final long[] slots = new long[chunkCount];
            for (int i = 0; i < chunkCount; i++) {
                try {
                    final long slot = allocateSlotLocked(i < lastIndex ? maxBlockSize : lastSlotSize);
                    if (slot < 0) {
                        // Unreachable while canAllocateSlotsLocked is exact. A handle of -1 would address
                        // memory outside the region, so never let one into an entry.
                        throw new IllegalStateException("The off-heap allocator ran out of slots after confirming that " + chunkCount + " were available");
                    }
                    slots[i] = slot;
                } catch (final Throwable e) {
                    // allocateSlotLocked can throw OutOfMemoryError (new Segment, slot BitSet growth).
                    // Without this rollback the chunks already reserved would stay occupied while no
                    // entry owned them, permanently losing that capacity.
                    final int reserved = i;
                    CacheCleanup.collect(e, () -> rollBackPartialAllocationLocked(slots, reserved));
                    throw e;
                }
            }

            return slots;
        }
    }

    /**
     * Whether {@code chunkCount} slots, the last of size {@code lastSlotSize} and the others of size
     * {@code maxBlockSize}, can all be allocated now. The answer is exact: a slot comes either from a
     * partially used segment of its own class or from a segment that is free or empty, and empty ones
     * can be reclaimed for any class. Caller holds the allocator lock.
     */
    private boolean canAllocateSlotsLocked(final int chunkCount, final int lastSlotSize) {
        final int slotsPerSegment = SEGMENT_SIZE / maxBlockSize;
        long wholeSegments = segments.length - dedicatedSegmentCount + emptyDedicatedSegmentCount;
        long needed = chunkCount;

        // Empty segments stay behind all partially used ones in a vacancy list, so an empty head
        // (counted in wholeSegments) means the class has no partially used segment.
        if (lastSlotSize != maxBlockSize) {
            needed--;
            final Segment head = vacancyHeads[classIndexOf(lastSlotSize)];
            if ((head == null || head.used == 0) && --wholeSegments < 0) {
                return false;
            }
        }

        needed -= wholeSegments * slotsPerSegment;
        for (Segment segment = vacancyHeads[classIndexOf(maxBlockSize)]; needed > 0; segment = segment.next) {
            if (segment == null || segment.used == 0) {
                return false;
            }
            needed -= segment.slotCount - segment.used;
        }

        return true;
    }

    /**
     * Releases the first {@code allocated} slots of a failed multi-chunk allocation, then returns
     * emptied segments to the free pool. Best-effort: a slot whose release fails stays allocated, but
     * every later slot is still released and reclamation still runs; the first failure is then
     * rethrown with later ones suppressed. Caller holds the allocator lock.
     */
    private void rollBackPartialAllocationLocked(final long[] slots, final int allocated) {
        Throwable failure = releaseEachLocked(slots, allocated);
        failure = CacheCleanup.collect(failure, this::reclaimEmptySegmentsLocked);

        if (failure != null) {
            rethrowUnchecked(failure);
        }
    }

    /**
     * Releases {@code slots[0..count)}, continuing past a slot whose release throws (that slot stays
     * allocated: releaseSlotLocked changes no state before its first step that could throw). Caller
     * holds the allocator lock.
     *
     * @return the first release failure, with later ones suppressed, or {@code null}
     * @throws AssertionError immediately, without releasing further slots, if a handle is stale (see
     *         {@link #releaseOneLocked})
     */
    private Throwable releaseEachLocked(final long[] slots, final int count) throws AssertionError {
        Throwable failure = null;

        for (int j = 0; j < count; j++) {
            failure = releaseOneLocked(slots[j], failure);
        }

        return failure;
    }

    /**
     * Releases one slot as a best-effort cleanup step: a failure (releaseSlotLocked allocates
     * nothing, so this is defensive) is returned, or suppressed onto {@code earlierFailure}, so the
     * caller can go on releasing other slots. An AssertionError is different: it is the
     * stale-handle bug detector in releaseSlotLocked, which must fail loudly without any further state
     * change, so it propagates at once (with {@code earlierFailure} attached as suppressed).
     *
     * @return the primary failure so far, or {@code null}
     */
    private Throwable releaseOneLocked(final long slot, final Throwable earlierFailure) throws AssertionError {
        try {
            releaseSlotLocked(slot);
            return earlierFailure;
        } catch (final AssertionError e) {
            CacheCleanup.suppressOnce(e, earlierFailure);
            throw e;
        } catch (final Throwable e) {
            return mergeFailure(earlierFailure, e);
        }
    }

    /**
     * Allocates one slot of the given class. Caller holds the allocator lock.
     *
     * <p>Failure atomicity: the only heap allocations are a segment's first {@code new Segment}
     * and the growth of a segment's slot {@link BitSet} on {@code set}; both happen before this
     * method reserves anything, and every later step (the pre-sized allocator BitSets, the
     * intrusive vacancy list) allocates nothing. An {@link OutOfMemoryError} therefore reserves
     * nothing and leaves the allocator consistent; only an on-demand reclamation of empty segments
     * that ran before {@code new Segment} stays done, which is harmless.
     */
    private long allocateSlotLocked(final int slotSize) {
        final int classIndex = classIndexOf(slotSize);
        final Segment available = vacancyHeads[classIndex];

        if (available != null) {
            final int slotIndex = available.slotBits.nextClearBit(available.nextFreeSlotHint);
            available.slotBits.set(slotIndex);
            available.nextFreeSlotHint = slotIndex + 1;

            if (available.used++ == 0) {
                emptyDedicatedSegmentCount--;
            }

            // Unlinking full segments keeps selection constant-time even when a class spans
            // many thousands of full segments. The first release links the segment back.
            if (available.used == available.slotCount) {
                unlinkVacancy(classIndex, available);
            }

            return packSlot(available.index, slotIndex);
        }

        // Every dedicated segment of this class is full; dedicate a fresh segment if one is free.
        int segmentIndex = dedicatedSegments.nextClearBit(nextFreeSegmentHint);

        if (segmentIndex >= segments.length && emptyDedicatedSegmentCount > 0) {
            // Segments emptied by remove/replace/expiry stay dedicated to their old class until
            // reclaimed. Reclaim them on demand here: otherwise this put would fail (spilling to
            // disk, or scheduling a vacate that evicts live entries) although memory is free.
            reclaimEmptySegmentsLocked();
            segmentIndex = dedicatedSegments.nextClearBit(nextFreeSegmentHint);
        }

        if (segmentIndex >= segments.length) {
            return -1;
        }

        Segment segment = segments[segmentIndex];
        if (segment == null) {
            // Allocates before any state change (see the method doc). A segment that is not yet
            // dedicated is harmless in the array: reclaimed segments stay there the same way.
            segment = new Segment(segmentIndex);
            segments[segmentIndex] = segment;
        }

        final int slotCount = SEGMENT_SIZE / slotSize;

        // Nothing from here on allocates: a fresh or reclaimed segment's slot BitSet is empty and
        // keeps at least one word, and dedicatedSegments is pre-sized.
        segment.slotBits.set(0);
        dedicatedSegments.set(segmentIndex);
        dedicatedSegmentCount++;
        nextFreeSegmentHint = segmentIndex + 1;
        segment.slotSize = slotSize;
        segment.slotCount = slotCount;
        segment.nextFreeSlotHint = 1;
        segment.used = 1;

        if (slotCount > 1) {
            linkVacancyFirst(classIndex, segment); // a single-slot segment is full right away
        }

        return packSlot(segmentIndex, 0);
    }

    private static int classIndexOf(final int slotSize) {
        return slotSize / MIN_BLOCK_SIZE - 1;
    }

    /** Links {@code segment} at the head of its class's vacancy list. Caller holds the allocator lock. */
    private void linkVacancyFirst(final int classIndex, final Segment segment) {
        final Segment head = vacancyHeads[classIndex];
        segment.prev = null;
        segment.next = head;

        if (head == null) {
            vacancyTails[classIndex] = segment;
        } else {
            head.prev = segment;
        }

        vacancyHeads[classIndex] = segment;
    }

    /** Links {@code segment} at the tail of its class's vacancy list. Caller holds the allocator lock. */
    private void linkVacancyLast(final int classIndex, final Segment segment) {
        final Segment tail = vacancyTails[classIndex];
        segment.next = null;
        segment.prev = tail;

        if (tail == null) {
            vacancyHeads[classIndex] = segment;
        } else {
            tail.next = segment;
        }

        vacancyTails[classIndex] = segment;
    }

    /** Unlinks {@code segment}, which must be in its class's vacancy list. Caller holds the allocator lock. */
    private void unlinkVacancy(final int classIndex, final Segment segment) {
        final Segment prev = segment.prev;
        final Segment next = segment.next;

        if (prev == null) {
            vacancyHeads[classIndex] = next;
        } else {
            prev.next = next;
        }

        if (next == null) {
            vacancyTails[classIndex] = prev;
        } else {
            next.prev = prev;
        }

        segment.prev = null;
        segment.next = null;
    }

    /** Releases every slot held by a memory entry. Safe to call at most once per entry. */
    private void releaseSlots(final Entry<V> entry) {
        if (entry.extraSlots == null) {
            synchronized (allocatorLock) {
                releaseSlotLocked(entry.firstSlot);
            }
        } else {
            releaseSlots(entry.extraSlots);
        }
    }

    /**
     * Releases raw slot handles for a retired entry. Unlike {@link #discardUninstalledSlots(long, long[])},
     * segments emptied here are not reclaimed immediately (so same-class puts can reuse them);
     * that is left to the next allocation that finds no free segment, the maintenance pass, a
     * vacate pass, or {@link #clear()}.
     */
    private void releaseSlots(final long[] slots) {
        final Throwable failure;

        synchronized (allocatorLock) {
            failure = releaseEachLocked(slots, slots.length);
        }

        if (failure != null) {
            rethrowUnchecked(failure);
        }
    }

    /** Releases an entry that never reached the map and immediately reclaims emptied segments. */
    private void discardUninstalledMemoryEntry(final Entry<V> entry) {
        discardUninstalledSlots(entry.firstSlot, entry.extraSlots);
    }

    /** Releases raw, unpublished slots and atomically returns newly empty segments to the free pool. */
    private void discardUninstalledSlots(final long firstSlot, final long[] extraSlots) {
        synchronized (allocatorLock) {
            Throwable failure = null;

            if (extraSlots == null) {
                failure = releaseOneLocked(firstSlot, failure);
            } else {
                failure = releaseEachLocked(extraSlots, extraSlots.length);
            }

            failure = CacheCleanup.collect(failure, this::reclaimEmptySegmentsLocked);

            if (failure != null) {
                rethrowUnchecked(failure);
            }
        }
    }

    private void releaseSlotLocked(final long slot) {
        final int segmentIndex = segmentIndexOf(slot);
        final Segment segment = segments[segmentIndex];
        final int slotIndex = slotIndexOf(slot);

        // A stale or duplicate handle (its slot is already free, possibly in a since-reclaimed
        // segment) must not decrement the count: a segment whose count reached zero while slots
        // were still live would be reclaimed and re-dedicated underneath them. Ignoring it also
        // lets the caller go on to release the rest of an entry's slots. It is an internal bug,
        // so the assertion makes it fail loudly wherever assertions are enabled (the test suite).
        if (segment == null || !segment.slotBits.get(slotIndex)) {
            assert false : "release of an unallocated off-heap slot (segment " + segmentIndex + ", slot " + slotIndex + ")";
            logger.warn("Ignoring release of an off-heap slot that is not allocated (segment " + segmentIndex + ", slot " + slotIndex + ")");
            return;
        }

        // No step below allocates (clearing a bit never grows the BitSet, the vacancy list is
        // intrusive, and classesWithEmptySegments is pre-sized), so a release cannot stop part-way.
        // The bit is cleared first all the same: if it ever threw, nothing would have changed yet.
        final int classIndex = classIndexOf(segment.slotSize);
        final boolean wasFull = segment.used == segment.slotCount;
        segment.slotBits.clear(slotIndex);

        if (slotIndex < segment.nextFreeSlotHint) {
            segment.nextFreeSlotHint = slotIndex;
        }

        final int remainingUsed = --segment.used;
        if (remainingUsed == 0) {
            emptyDedicatedSegmentCount++;
            classesWithEmptySegments.set(classIndex);

            // Keep all empty segments at the tail so allocations fill partial segments first and
            // reclamation can stop at the first non-empty segment from the tail.
            if (wasFull) {
                linkVacancyLast(classIndex, segment);
            } else if (segment.next != null) {
                unlinkVacancy(classIndex, segment);
                linkVacancyLast(classIndex, segment);
            }
        } else if (wasFull) {
            // A full segment is unlinked from its vacancy list; link it back at the head once its
            // first slot is freed while other slots remain occupied.
            linkVacancyFirst(classIndex, segment);
        }
    }

    /**
     * Returns fully empty segments to the free pool so they can be re-dedicated to any slot size.
     * Called by the maintenance pass, the vacate pass, {@link #clear()}, and the cleanup of an entry
     * the map failed to link; allocation and the discarding of unpublished slots already hold the
     * lock and call {@link #reclaimEmptySegmentsLocked()} directly.
     */
    private void reclaimEmptySegments() {
        synchronized (allocatorLock) {
            reclaimEmptySegmentsLocked();
        }
    }

    /** Returns all empty dedicated segments to the free pool. Caller holds the allocator lock. */
    private void reclaimEmptySegmentsLocked() {
        if (emptyDedicatedSegmentCount == 0) {
            classesWithEmptySegments.clear();
            return;
        }

        // Visit only size classes that had a segment become empty rather than scanning up to 16,384 lists.
        for (int classIndex = classesWithEmptySegments.nextSetBit(0); classIndex >= 0; classIndex = classesWithEmptySegments.nextSetBit(classIndex + 1)) {
            Segment segment;
            while ((segment = vacancyTails[classIndex]) != null && segment.used == 0) {
                unlinkVacancy(classIndex, segment);
                dedicatedSegments.clear(segment.index);
                dedicatedSegmentCount--;
                segment.slotSize = 0;
                segment.slotCount = 0;
                segment.nextFreeSlotHint = 0;
                emptyDedicatedSegmentCount--;
                nextFreeSegmentHint = Math.min(nextFreeSegmentHint, segment.index);
            }
        }

        classesWithEmptySegments.clear();
    }

    /** Builds the per-class, per-segment occupied-slot detail for {@link #stats()}. */
    private Map<Integer, Map<Integer, Integer>> snapshotOccupiedSlots() {
        final int[] slotSizes;
        final int[] segmentIndices;
        final int[] usedCounts;
        int count = 0;

        synchronized (allocatorLock) {
            final int cardinality = dedicatedSegmentCount;
            if (cardinality == 0) {
                return Map.of();
            }

            slotSizes = new int[cardinality];
            segmentIndices = new int[cardinality];
            usedCounts = new int[cardinality];

            // Vacancy lists omit full segments. Copy the raw primitive fields under allocatorLock
            // and build the nested Maps outside the lock to minimize allocator contention.
            for (int index = dedicatedSegments.nextSetBit(0); index >= 0; index = dedicatedSegments.nextSetBit(index + 1)) {
                final Segment segment = segments[index];
                slotSizes[count] = segment.slotSize;
                segmentIndices[count] = segment.index;
                usedCounts[count] = segment.used;
                count++;
            }
        }

        final Map<Integer, Map<Integer, Integer>> grouped = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            grouped.computeIfAbsent(slotSizes[i], _ -> new LinkedHashMap<>()).put(segmentIndices[i], usedCounts[i]);
        }

        grouped.replaceAll((_, segmentSlots) -> Collections.unmodifiableMap(segmentSlots));
        return OffHeapCacheStats.wrapTrustedOccupiedSlots(Collections.unmodifiableMap(grouped));
    }

    // ------------------------------------------------------------------------- copy and helpers

    /**
     * Whether a value of the given serialized size could be placed in the region in any allocator
     * state. Comparing the raw size with the capacity is not enough: every chunk occupies a slot
     * rounded up to its size class, each class needs whole segments of its own, and the final
     * partial chunk usually belongs to a different class than the full {@code maxBlockSize}
     * chunks. The value therefore needs at least
     * {@code ceil(maxBlockSizeSlots / slotsPerSegment)} segments for its {@code maxBlockSize}
     * slots, plus one more segment when the final chunk uses a smaller class; if that exceeds the
     * segment count, placement is impossible even in an empty cache.
     */
    private boolean canEverFitInMemory(final int size) {
        if (size <= maxBlockSize) {
            return true; // Every region contains at least one segment, large enough for any single slot.
        }

        if (size > capacityInBytes) {
            return false;
        }

        final int chunkCount = chunkCountOf(size);
        final boolean finalChunkUsesMaxClass = slotSizeOfSingle(size - (chunkCount - 1) * maxBlockSize) == maxBlockSize;
        final long maxClassSlots = finalChunkUsesMaxClass ? chunkCount : chunkCount - 1L;
        final int slotsPerSegment = SEGMENT_SIZE / maxBlockSize;
        final long segmentsNeeded = (maxClassSlots + slotsPerSegment - 1) / slotsPerSegment + (finalChunkUsesMaxClass ? 0 : 1);

        return segmentsNeeded <= segmentCount;
    }

    /** The number of slots a value of the given serialized size occupies. */
    private int chunkCountOf(final int size) {
        // Long arithmetic: for a size close to Integer.MAX_VALUE (legal when the capacity is
        // large enough), `size + maxBlockSize - 1` would overflow int and go negative.
        return size <= maxBlockSize ? 1 : (int) (((long) size + maxBlockSize - 1) / maxBlockSize);
    }

    /** The slot-size class for a single chunk of size {@code chunkSize <= maxBlockSize}. */
    private static int slotSizeOfSingle(final int chunkSize) {
        return chunkSize <= 0 ? MIN_BLOCK_SIZE : roundUpToMinBlock(chunkSize);
    }

    /** The slot-rounded native memory a value of the given serialized size occupies. */
    private static long occupiedMemoryOf(final int size) {
        // Full chunks are already aligned, so rounding the whole payload once is equivalent
        // to rounding its last slot. Use long because the result can reach 2^31 bytes.
        return (Math.max(1L, size) + MIN_BLOCK_SIZE - 1) & -((long) MIN_BLOCK_SIZE);
    }

    private static int roundUpToMinBlock(final int size) {
        return (size + MIN_BLOCK_SIZE - 1) & -MIN_BLOCK_SIZE;
    }

    private static long packSlot(final int segmentIndex, final int slotIndex) {
        return ((long) segmentIndex << SLOT_INDEX_BITS) | slotIndex;
    }

    private static int segmentIndexOf(final long slot) {
        return (int) (slot >>> SLOT_INDEX_BITS);
    }

    private static int slotIndexOf(final long slot) {
        return (int) (slot & SLOT_INDEX_MASK);
    }

    private long addressOf(final long slot, final int slotSize) {
        return baseAddress + (long) segmentIndexOf(slot) * SEGMENT_SIZE + (long) slotIndexOf(slot) * slotSize;
    }

    /** Copies the written prefix without changing the caller's position, limit, or mark. */
    private static byte[] bufferBytes(final ByteBuffer buffer, final int size) {
        if (size == 0) {
            return N.EMPTY_BYTE_ARRAY;
        }

        final byte[] bytes = new byte[size];
        buffer.get(0, bytes);
        return bytes;
    }

    /** A run starts in a full-sized slot unless it consists solely of a shorter final chunk. */
    final long chunkAddress(final long slot, final int length) {
        return addressOf(slot, length >= maxBlockSize ? maxBlockSize : slotSizeOfSingle(length));
    }

    /**
     * Returns the exclusive end of a run of adjacent slots. All slots within a segment
     * have the same size, including a partially filled last slot. Keep individual calls
     * for subclasses that implement their own per-slot copy hooks.
     */
    final int contiguousSlotEnd(final long[] slots, final int start) {
        int end = start + 1;
        if (getClass() == OffHeapCache.class || getClass() == ForeignMemoryOffHeapCache.class) {
            while (end < slots.length && slots[end] == slots[end - 1] + 1 && segmentIndexOf(slots[end]) == segmentIndexOf(slots[start])) {
                end++;
            }
        }
        return end;
    }

    /** Stages the written prefix of a direct or read-only buffer one slot at a time. */
    void copyBufferToMemory(final ByteBuffer src, final int size, final long firstSlot, final long[] slots) {
        if (size == 0) {
            copyToMemory(addressOf(firstSlot, MIN_BLOCK_SIZE), N.EMPTY_BYTE_ARRAY, 0, 0);
            return;
        }

        final byte[] scratch = Objectory.createByteArrayBuffer(Math.min(size, maxBlockSize));
        try {
            for (int i = 0, copied = 0; copied < size; i++) {
                final int length = Math.min(maxBlockSize, size - copied);
                final long slot = slots == null ? firstSlot : slots[i];
                src.get(copied, scratch, 0, length);
                copyToMemory(chunkAddress(slot, length), scratch, 0, length);
                copied += length;
            }
        } finally {
            Objectory.recycle(scratch);
        }
    }

    /**
     * Transfers bytes between an array and slots that are either unpublished (write)
     * or protected by the entry's shared read hold (read).
     *
     * @throws RuntimeException if a native-memory copy hook throws an unchecked exception
     */
    private void copyMultiSlotBytes(final int size, final long[] slots, final byte[] bytes, final int bytesOffset, final boolean write) {
        for (int i = 0, copied = 0; i < slots.length;) {
            final int end = contiguousSlotEnd(slots, i);
            final int length = end == slots.length ? size - copied : (end - i) * maxBlockSize;
            final long address = chunkAddress(slots[i], length);
            if (write) {
                copyToMemory(address, bytes, bytesOffset + copied, length);
            } else {
                copyFromMemory(address, bytes, bytesOffset + copied, length);
            }
            copied += length;
            i = end;
        }
    }

    /**
     * Creates and fills a memory entry, returning every allocated slot if construction or copying
     * fails before the entry can be offered to the map.
     *
     * @throws RuntimeException if a native-memory copy hook throws an unchecked exception
     */
    private Entry<V> createMemoryEntry(final Type<V> type, final int size, final long liveTime, final long maxIdleTime, final long firstSlot,
            final long[] extraSlots, final byte[] bytes, final int bytesOffset, final ByteBuffer buffer) throws RuntimeException {
        try {
            // Perform the potentially expensive native copy before starting the entry's TTL/idle
            // clocks. The resulting ActivityPrint is created before map installation begins,
            // matching the disk path, whose clock starts only after its store write completes.
            if (buffer != null) {
                copyBufferToMemory(buffer, size, firstSlot, extraSlots);
            } else if (extraSlots == null) {
                copyToMemory(chunkAddress(firstSlot, size), bytes, bytesOffset, size);
            } else {
                copyMultiSlotBytes(size, extraSlots, bytes, bytesOffset, true);
            }

            return new Entry<>(type, size, liveTime, maxIdleTime, firstSlot, extraSlots);
        } catch (final Throwable e) {
            // Throwable, as in doPut: a copy hook can throw a checked exception undeclared, which must
            // not strand the slots either. A cleanup failure must not replace the copy failure.
            CacheCleanup.collect(e, () -> discardUninstalledSlots(firstSlot, extraSlots));
            throw e;
        }
    }

    /**
     * Reassembles an entry's serialized bytes from its slots. Caller holds the entry's shared read hold.
     *
     * @throws RuntimeException if a native-memory copy hook throws an unchecked exception
     */
    private void copyEntryFromMemory(final Entry<V> entry, final byte[] bytes) throws RuntimeException {
        if (entry.extraSlots == null) {
            copyFromMemory(chunkAddress(entry.firstSlot, entry.size), bytes, 0, entry.size);
            return;
        }

        copyMultiSlotBytes(entry.size, entry.extraSlots, bytes, 0, false);
    }

    /**
     * Reconstructs a non-null cache value consistently for every storage tier.
     *
     * @throws RuntimeException if the configured deserializer throws an unchecked exception
     * @throws IllegalStateException if the configured deserializer returns {@code null}
     */
    @SuppressWarnings("unchecked")
    private V deserializeValue(final byte[] bytes, final Type<V> type) throws RuntimeException, IllegalStateException {
        final V value;

        if (type.isPrimitiveByteArray()) {
            value = (V) bytes;
        } else if (type.isByteBuffer()) {
            // Even ordinary allocateDirect() buffers extend MappedByteBuffer on this JDK.
            // Preserve heap reconstruction for all buffer inputs instead of allocating native
            // memory on every read based on that shared implementation superclass.
            value = (V) ByteBufferType.valueOf(bytes);
        } else {
            if (usesJsonReader && !KryoFallback.isChecked()) {
                deferWarning(KRYO_FALLBACK_WARNING, null);
            }
            value = deserializer.apply(bytes, type);
        }

        if (value == null) {
            throw new IllegalStateException("Failed to reconstruct cache value: the configured deserializer returned null");
        }

        return value;
    }

    /** Whether values of this type are stored as their raw bytes, bypassing the serializer and deserializer. */
    private static boolean isRawValueType(final Type<?> type) {
        return type.isPrimitiveByteArray() || type.isByteBuffer();
    }

    private static long elapsedMillisSince(final long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /**
     * Checks that this cache is open.
     *
     * @throws IllegalStateException if this cache has been closed
     */
    private void assertNotClosed() throws IllegalStateException {
        if (closed) {
            throw new IllegalStateException("This off-heap cache has been closed");
        }
    }

    // -------------------------------------------------------------------------- nested types

    /**
     * A cache entry: immutable identity (type, size, storage) plus a mutable lifecycle guarded by
     * an inline reentrant reader-writer lock. Memory-backed entries hold packed slot handles;
     * disk-backed entries hold {@link #NO_SLOT} in {@link #firstSlot} ({@link #extraSlots} is
     * {@code null}) and their bytes live in the {@link OffHeapStore} under the cache key.
     *
     * <p>Lifecycle protocol: concurrent readers acquire a shared read hold via
     * {@link #tryBeginRead()} / {@link #endRead()} so hot-key native copies and store fetches run
     * in parallel. Writers (same-key mutations, promotions, and retirements) acquire
     * {@code synchronized (this)} followed by {@link #lockWrite()} (waiting for active readers to
     * drain) before mutating or retiring the entry, and latch {@link #FREED_MASK} in
     * {@link #unlockWrite()} once {@link #freed} is set. (The one write outside the monitor is
     * {@code close()} calling {@link #markFreedOnClose()} under the exclusive lifecycle write lock.)
     */
    static final class Entry<T> {
        static final long NO_SLOT = -1L;

        private static final int WRITER_MASK = 1 << 31;
        private static final int FREED_MASK = 1 << 30;
        private static final int READER_MASK = (1 << 30) - 1;
        private static final int PROMOTING_BIT = 1;
        private static final int TOUCH_LOCK_BIT = 1 << 1;

        private static final VarHandle RW_STATE = fieldHandle(MethodHandles.lookup(), "rwState", int.class);
        private static final VarHandle FLAGS = fieldHandle(MethodHandles.lookup(), "flags", int.class);

        final Type<T> type;
        final int size;
        /** Packed first slot handle ({@code segmentIndex << 14 | slotIndex}); {@link #NO_SLOT} = disk-backed. */
        final long firstSlot;
        /** Full slot array for multi-chunk memory entries; {@code null} for single-slot and disk-backed entries. */
        final long[] extraSlots;
        /** Creation time, TTL/idle limits, last-access time, and access count (internally atomic/volatile). */
        final ActivityPrint activityPrint;
        /** One-way flag; written under the exclusive write hold (or by close()), read as a fast hint. */
        volatile boolean freed;
        /**
         * Whether the {@code storeSelector} routed this disk-backed value disk-only ({@code 2}) when
         * it was put; such an entry is never promoted into memory. Recorded at put time, so the
         * selector is not consulted again on reads. Always {@code false} for memory entries and for
         * values that reached the disk tier through default routing.
         */
        final boolean diskOnly;
        /** Private bit flags: {@link #PROMOTING_BIT} (single-flight promotion) and {@link #TOUCH_LOCK_BIT} (monotonic touch guard). */
        @SuppressWarnings("unused")
        private volatile int flags;
        /** Inline reader-writer state: {@link #WRITER_MASK}, {@link #FREED_MASK}, and active reader count. */
        private volatile int rwState;
        /**
         * Reentrancy depth of the thread currently holding the exclusive write hold under
         * {@code synchronized (this)}; at most 2. A {@code byte} because an {@code int} would push the
         * object past 48 bytes, costing every cached entry another 8.
         */
        private byte writeDepth;

        /**
         * Creates an entry with fresh expiration metadata.
         *
         * @throws IllegalArgumentException if {@code liveTime} or {@code maxIdleTime} is not positive
         */
        Entry(final Type<T> type, final int size, final long liveTime, final long maxIdleTime, final long firstSlot, final long[] extraSlots)
                throws IllegalArgumentException {
            this(type, size, new ActivityPrint(liveTime, maxIdleTime), firstSlot, extraSlots, false);
        }

        /**
         * Creates a disk-backed entry with fresh expiration metadata.
         *
         * @param diskOnly whether the {@code storeSelector} routed this value disk-only, which bars
         *                 its promotion into memory
         * @throws IllegalArgumentException if {@code liveTime} or {@code maxIdleTime} is not positive
         */
        Entry(final Type<T> type, final int size, final long liveTime, final long maxIdleTime, final boolean diskOnly) throws IllegalArgumentException {
            this(type, size, new ActivityPrint(liveTime, maxIdleTime), NO_SLOT, null, diskOnly);
        }

        Entry(final Type<T> type, final int size, final ActivityPrint activityPrint, final long firstSlot, final long[] extraSlots) {
            this(type, size, activityPrint, firstSlot, extraSlots, false);
        }

        private Entry(final Type<T> type, final int size, final ActivityPrint activityPrint, final long firstSlot, final long[] extraSlots,
                final boolean diskOnly) {
            this.type = type;
            this.size = size;
            this.activityPrint = activityPrint;
            this.firstSlot = firstSlot;
            this.extraSlots = extraSlots;
            this.diskOnly = diskOnly;
        }

        boolean isMemory() {
            return firstSlot != NO_SLOT;
        }

        private boolean hasExpiration() {
            return activityPrint.getMaxLiveTime() != Long.MAX_VALUE || activityPrint.getMaxIdleTime() != Long.MAX_VALUE;
        }

        /** Avoid reading the clock when neither TTL nor idle timeout is configured. */
        boolean isExpired() {
            return hasExpiration() && activityPrint.isExpired();
        }

        /**
         * Acquires a shared read hold on this entry's backing bytes. Returns {@code false} if the
         * entry is already retired or retires while waiting for an exclusive writer.
         */
        boolean tryBeginRead() {
            boolean interrupted = false;
            try {
                while (true) {
                    final int state = rwState;
                    if ((state & FREED_MASK) != 0 || freed) {
                        return false;
                    }
                    if ((state & WRITER_MASK) != 0) {
                        synchronized (this) {
                            if ((rwState & WRITER_MASK) != 0) {
                                try {
                                    wait();
                                } catch (final InterruptedException e) {
                                    interrupted = true;
                                }
                            }
                        }
                        continue;
                    }
                    if ((state & READER_MASK) == READER_MASK) {
                        Thread.onSpinWait();
                        continue;
                    }
                    if (RW_STATE.compareAndSet(this, state, state + 1)) {
                        if (freed) {
                            endRead();
                            return false;
                        }
                        return true;
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        /** Releases a shared read hold previously acquired by {@link #tryBeginRead()}. */
        void endRead() {
            final int prev = (int) RW_STATE.getAndAdd(this, -1);
            if ((prev & WRITER_MASK) != 0 && (prev & READER_MASK) == 1) {
                synchronized (this) {
                    notifyAll();
                }
            }
        }

        /**
         * Acquires the exclusive write hold, waiting for all in-flight readers to finish. Reentrant
         * for the same writer thread. Caller must hold {@code synchronized (this)}. For published
         * entries the map bin or exclusive lifecycle lock also serializes writers. Waiting for
         * readers releases the entry monitor, so the outer lock makes a positive depth mean reentrancy.
         */
        void lockWrite() {
            if (writeDepth++ > 0) {
                return;
            }

            int state;
            do {
                state = rwState;
            } while (!RW_STATE.compareAndSet(this, state, state | WRITER_MASK));

            boolean interrupted = false;
            while ((rwState & READER_MASK) != 0) {
                try {
                    wait();
                } catch (final InterruptedException e) {
                    interrupted = true;
                }
            }

            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        /**
         * Releases one level of the exclusive write hold. When the outermost write hold ends,
         * latches {@link #FREED_MASK} if retired or clears {@link #WRITER_MASK} otherwise, waking
         * any readers waiting on the entry monitor. Caller must hold {@code synchronized (this)}.
         */
        void unlockWrite() {
            if (--writeDepth == 0) {
                rwState = freed ? FREED_MASK : 0;
                notifyAll();
            }
        }

        /** Marks a memory entry freed during exclusive {@code close()} shutdown. */
        void markFreedOnClose() {
            freed = true;
            rwState = FREED_MASK;
        }

        boolean tryStartPromotion() {
            return ((int) FLAGS.getAndBitwiseOr(this, PROMOTING_BIT) & PROMOTING_BIT) == 0;
        }

        void finishPromotion() {
            FLAGS.getAndBitwiseAnd(this, ~PROMOTING_BIT);
        }

        /**
         * Records an access while keeping {@code lastAccessTime} monotonic under concurrent shared
         * read holds. Skips locking when another reader already recorded the current millisecond,
         * and uses the private {@link #TOUCH_LOCK_BIT} spin guard rather than locking on the
         * exposed {@link #activityPrint} (which caller promotion predicates can synchronize on).
         */
        void touch() {
            if (System.currentTimeMillis() > activityPrint.getLastAccessTime()) {
                int spins = 0;
                while (((int) FLAGS.getAndBitwiseOr(this, TOUCH_LOCK_BIT) & TOUCH_LOCK_BIT) != 0) {
                    if (++spins < 64) {
                        Thread.onSpinWait();
                    } else {
                        Thread.yield();
                    }
                }
                try {
                    if (System.currentTimeMillis() > activityPrint.getLastAccessTime()) {
                        activityPrint.updateLastAccessTime();
                    }
                } finally {
                    FLAGS.getAndBitwiseAnd(this, ~TOUCH_LOCK_BIT);
                }
            }
            activityPrint.updateAccessCount();
        }
    }

    /**
     * A 1 MB region of the native allocation, dynamically dedicated to one slot-size class.
     * All fields except {@code index} are guarded by the allocator lock.
     */
    static final class Segment {
        final int index;
        /** Current slot size; meaningful only while the segment is dedicated. */
        int slotSize;
        /** Slots per segment at the current slot size ({@code SEGMENT_SIZE / slotSize}); 0 while not dedicated. */
        int slotCount;
        final BitSet slotBits = new BitSet();
        /** Lower bound for the next free-slot scan in {@link #slotBits}. */
        int nextFreeSlotHint;
        int used;
        /** Neighbors in its class's vacancy list; both {@code null} while unlinked (full or not dedicated) or alone. */
        Segment prev;
        Segment next;

        Segment(final int index) {
            this.index = index;
        }
    }

    /**
     * Lock-free min/max/average accumulator for disk I/O times in milliseconds. Observations
     * come from monotonic-clock differences and are therefore never negative.
     */
    private static final class TimingStats {
        private final LongAdder count = new LongAdder();
        private final LongAdder sum = new LongAdder();
        private final AtomicLong min = new AtomicLong(Long.MAX_VALUE);
        private final AtomicLong max = new AtomicLong(0L);

        void record(final long millis) {
            // Update extrema before publishing count so snapshot() never observes count > 0 with uninitialized min.
            long prevMin = min.get();
            while (millis < prevMin && !min.compareAndSet(prevMin, millis)) {
                prevMin = min.get();
            }

            long prevMax = max.get();
            while (millis > prevMax && !max.compareAndSet(prevMax, millis)) {
                prevMax = max.get();
            }

            sum.add(millis);
            count.increment();
        }

        /**
         * Captures the timing extrema and mean. The mean is clamped into the sampled minimum and
         * maximum (concurrent updates can be sampled between fields), so it is always within them.
         *
         * @throws IllegalArgumentException if accumulator overflow made the count or the sum negative
         */
        MinMaxAvg snapshot() throws IllegalArgumentException {
            final long c = count.sum();
            if (c == 0L) {
                return OffHeapCacheStats.ZERO;
            }

            final long s = sum.sum();
            if (c < 0L || s < 0L) {
                throw new IllegalArgumentException("Disk timing accumulator overflowed: count=" + c + ", sum=" + s);
            }

            final long sampledMin = min.get();
            final long sampledMax = max.get();
            if (sampledMin == Long.MAX_VALUE || sampledMin > sampledMax) {
                return OffHeapCacheStats.ZERO;
            }

            // Non-atomic LongAdder/AtomicLong sampling under concurrent writes can observe sum/count
            // slightly outside [sampledMin, sampledMax]; clamp to preserve MinMaxAvg's ordering invariant.
            final double rawAvg = Numbers.round((double) s / c, 2);
            final double clampedAvg = Math.clamp(rawAvg, sampledMin, sampledMax);
            return new MinMaxAvg(sampledMin, sampledMax, clampedAvg);
        }
    }
}
