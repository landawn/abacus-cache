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

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import com.esotericsoftware.kryo.KryoException;
import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.KryoSerConfig;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.N;

import net.spy.memcached.CachedData;
import net.spy.memcached.transcoders.Transcoder;

/**
 * A Memcached {@link Transcoder} implementation that uses Kryo for serialization.
 * Values do not need to implement {@link java.io.Serializable}; their classes must instead be
 * supported by the configured Kryo serializers. Payload size and serialization cost depend on
 * the object graph and serializer configuration.
 *
 * <p>Every reader and writer of a cache key must use compatible Kryo versions, registrations,
 * serializers, and class definitions. These payloads are not interchangeable with the stock
 * SpyMemcached transcoder's format, even though this transcoder stores a flag value of zero.
 * By default, the cache preserves {@link java.sql.Timestamp} nanoseconds, keeps the offset of a
 * {@link java.time.ZonedDateTime} whose local time occurs twice when clocks go back, accesses
 * {@link java.util.UUID} without reflection and reads all three types in their previous default
 * formats. An existing global UUID registration, or a custom timestamp or {@code ZonedDateTime}
 * serializer, takes precedence.
 * The default-parser constructors check Kryo availability. The first operation needing the shared parser
 * inspects the registrations. Complete all {@link ParserFactory#registerKryo} calls before using
 * the default codecs and keep the configuration identical on every node. Upgrade readers before
 * writing UUIDs, sub-millisecond timestamps or the later occurrence of a repeated local time,
 * or use a fresh key namespace. If a global registration displaces {@code ZonedDateTime} from
 * its built-in ID, the cache assigns it a free ID. In that case, upgrade readers before writing
 * any {@code ZonedDateTime}. A caller-supplied parser retains its own registrations and serializers.
 *
 * <p><b>&#9888;&#65039; Circular references are not supported:</b> {@link KryoParser}
 * creates its Kryo instances with reference tracking disabled (Kryo's default), so encoding an
 * object graph with a cycle (e.g., a bidirectional parent/child link) recurses until the stack
 * overflows (the {@link StackOverflowError} may surface wrapped inside a Kryo serialization
 * error), and even acyclic shared references are duplicated in the payload
 * (object identity is not preserved on decode). {@code KryoParser} does not expose Kryo's
 * reference-tracking option, so there is no configuration workaround: cache only value types
 * whose object graphs are trees.
 *
 * <p><b>Thread Safety:</b> This class is thread-safe. Concurrency safety is delegated to the
 * underlying {@link KryoParser} (either the shared default parser or a caller-supplied parser), which internally pools Kryo/Output/Input instances.
 * The pool is guarded by internal locks rather than thread-locals, so highly concurrent
 * encode/decode workloads may contend on the shared pool; correctness is unaffected. Treat parser
 * configuration as initialization-only: finish class registration and other configuration before
 * the first concurrent encode/decode, and do not mutate the parser while it is in use.
 * Registered custom serializers must also support concurrent use, and callers must not mutate
 * an object graph while it is being encoded.
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Create a custom connection factory with Kryo transcoder
 * ConnectionFactory connFactory = new DefaultConnectionFactory() {
 *     @Override
 *     public Transcoder<Object> getDefaultTranscoder() {
 *         return new KryoTranscoder<>();
 *     }
 * };
 *
 * MemcachedClient client = new MemcachedClient(connFactory, addresses);
 * }</pre>
 *
 * @param <T> the type of objects to transcode
 * @see Transcoder
 * @see KryoParser
 */
public class KryoTranscoder<T> implements Transcoder<T> {

    private static void requireKryoAvailable() throws IllegalStateException {
        if (!ParserFactory.isKryoParserAvailable()) {
            throw new IllegalStateException("Kryo is required by KryoTranscoder but is not available;"
                    + " add the optional com.esotericsoftware:kryo dependency, make sure abacus-common's KryoParser can be"
                    + " initialized (on JDK 17+ it may need --add-opens for java.base packages), or use another transcoder");
        }
    }

    private KryoParser parser() {
        // A counter-only or presence-only Memcached client never needs the cache codecs.
        return customParser == null ? CacheKryo.sharedParser() : customParser;
    }

    /** Makes the streaming {@link KryoParser#serialize} write the same bytes as {@link KryoParser#encode}. */
    private static final KryoSerConfig ENCODING_CONFIG = new KryoSerConfig().setWriteClass(true);

    private final KryoParser customParser;

    private final int maxSize;

    /**
     * Creates a new {@code KryoTranscoder} configured with the default maximum size.
     * The default value is {@link CachedData#MAX_SIZE}. Objects whose serialized form
     * exceeds this size will fail to cache and {@link #encode(Object)} will throw
     * {@link IllegalArgumentException}.
     *
     * <p>This 20 MB default is larger than memcached's default item size limit of 1 MB (the
     * server's {@code -I} option, which also counts the key and per-item overhead). A payload
     * between the two limits passes {@code encode} but is refused by the server with a
     * {@code SERVER_ERROR}, which spymemcached's text protocol handles as a connection failure: it
     * reconnects, cancelling the other operations awaiting replies on that connection. To reject
     * such values locally, use {@link #KryoTranscoder(int)} with a limit below the server's.
     *
     * <p>This constructor is suitable for most use cases where the default size limit
     * is appropriate. For custom size requirements, use {@link #KryoTranscoder(int)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create transcoder with the default max size
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>();
     * int max = transcoder.getMaxSize();   // CachedData.MAX_SIZE
     *
     * // Encode then decode round-trips the value
     * CachedData encoded = transcoder.encode("Alice");
     * String decoded = transcoder.decode(encoded);   // "Alice" -- equal to the encoded value
     * }</pre>
     *
     * @throws IllegalStateException if the optional Kryo dependency is unavailable
     * @see #KryoTranscoder(int)
     * @see CachedData#MAX_SIZE
     */
    public KryoTranscoder() throws IllegalStateException {
        this(CachedData.MAX_SIZE);
    }

    /**
     * Creates a new {@code KryoTranscoder} with the specified maximum size.
     * Objects whose serialized form exceeds {@code maxSize} cannot be cached, and
     * {@link #encode(Object)} will throw {@link IllegalArgumentException} when this limit is
     * exceeded. Enforcing a maximum size prevents oversized objects from being stored in the
     * cache and helps maintain predictable memory usage.
     *
     * <p>Use this constructor when you need to enforce custom size limits based on your
     * application's memory constraints or cache infrastructure requirements. SpyMemcached also
     * applies this limit to entries it reads (see {@link #getMaxSize()}). Direct calls to
     * {@link #decode(CachedData)} enforce it too. Do not set it below the size of entries
     * written by other clients that share the cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create transcoder with a 1MB max size
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>(1024 * 1024);
     * int max = transcoder.getMaxSize();   // 1048576 -- the value passed in
     *
     * // A non-positive maxSize is rejected
     * new KryoTranscoder<String>(0);    // throws IllegalArgumentException
     * new KryoTranscoder<String>(-1);   // throws IllegalArgumentException
     *
     * // Use with a custom ConnectionFactory
     * ConnectionFactory connFactory = new DefaultConnectionFactory() {
     *     @Override
     *     public Transcoder<Object> getDefaultTranscoder() {
     *         return new KryoTranscoder<>(512 * 1024);   // 512KB limit
     *     }
     * };
     * }</pre>
     *
     * @param maxSize the maximum size in bytes for cached objects; must be positive
     * @throws IllegalArgumentException if {@code maxSize} is not positive
     * @throws IllegalStateException if the optional Kryo dependency is unavailable
     * @see #KryoTranscoder(int, KryoParser)
     */
    public KryoTranscoder(final int maxSize) throws IllegalArgumentException, IllegalStateException {
        // An invalid size must fail before checking the optional Kryo dependency.
        this.maxSize = N.checkArgPositive(maxSize, cs.maxSize);
        requireKryoAvailable();
        customParser = null;
    }

    /**
     * Creates a new {@code KryoTranscoder} with the default maximum size ({@link CachedData#MAX_SIZE})
     * and a caller-supplied {@link KryoParser}.
     * Use this constructor to control Kryo configuration - most importantly pre-registering classes,
     * which can make the serialized form more compact. For wire-format stability, use explicit,
     * stable registration IDs. An ID assigned without an explicit one depends on the whole registration
     * sequence: this parser's registration calls and their order, the global registrations made through
     * {@link ParserFactory#registerKryo}, and the abacus-common version. Every process that reads or
     * writes the same entries must agree on all three, so only explicit IDs stay stable across
     * deployments that register classes differently or upgrade the library.
     *
     * <p><b>Thread Safety:</b> The supplied {@link KryoParser} must be safe for concurrent use; the
     * bundled parsers pool Kryo/Output/Input instances internally. Complete all registrations and
     * configuration before passing this transcoder to concurrent clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoParser parser = ParserFactory.createKryoParser();
     * parser.register(User.class, 100);   // reserve this ID for User on every reader and writer
     * KryoTranscoder<User> transcoder = new KryoTranscoder<>(parser);
     * }</pre>
     *
     * @param kryoParser the Kryo parser to use for serialization; must not be {@code null}
     * @throws IllegalArgumentException if {@code kryoParser} is {@code null}
     * @see #KryoTranscoder(int, KryoParser)
     */
    public KryoTranscoder(final KryoParser kryoParser) throws IllegalArgumentException {
        this(CachedData.MAX_SIZE, kryoParser);
    }

    /**
     * Creates a new {@code KryoTranscoder} with the specified maximum size and a caller-supplied
     * {@link KryoParser}.
     * Objects whose serialized form exceeds {@code maxSize} cannot be cached, and
     * {@link #encode(Object)} will throw {@link IllegalArgumentException} when this limit is exceeded.
     * Supplying the parser lets callers control Kryo configuration (e.g. class pre-registration for
     * compactness, with explicit stable IDs when wire compatibility matters) rather than relying on
     * the shared default parser.
     *
     * <p><b>Thread Safety:</b> The supplied {@link KryoParser} must be safe for concurrent use; the
     * bundled parsers pool Kryo/Output/Input instances internally. Complete all registrations and
     * configuration before passing this transcoder to concurrent clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoParser parser = ParserFactory.createKryoParser();   // configure / register classes as needed
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>(512 * 1024, parser);
     * }</pre>
     *
     * @param maxSize the maximum size in bytes for cached objects; must be positive
     * @param kryoParser the Kryo parser to use for serialization; must not be {@code null}
     * @throws IllegalArgumentException if {@code maxSize} is not positive or {@code kryoParser} is {@code null}
     */
    public KryoTranscoder(final int maxSize, final KryoParser kryoParser) throws IllegalArgumentException {
        this.maxSize = N.checkArgPositive(maxSize, cs.maxSize);
        customParser = N.checkArgNotNull(kryoParser, cs.kryoParser);
    }

    /**
     * Indicates whether this transcoder supports asynchronous decoding.
     * This implementation always returns {@code false}, opting out of SpyMemcached's decoder
     * executor. Decoding cost depends on the payload and configured serializers.
     *
     * <p>This method is called by SpyMemcached to determine whether the decode operation should
     * be scheduled on a worker thread. For plain and bulk gets, returning {@code false} makes
     * SpyMemcached decode lazily on the thread that retrieves the future's value; a timed future
     * wait does not bound this synchronous decoding work. SpyMemcached's CAS reads ({@code gets})
     * and get-and-touch operations do not consult this method: they decode eagerly on the
     * client's I/O thread, where a decode failure is handled as a connection error.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>();
     * CachedData data = transcoder.encode("Bob");
     *
     * // Async decoding is never supported, regardless of the argument
     * boolean supportsAsync = transcoder.asyncDecode(data);   // false
     * boolean forNull = transcoder.asyncDecode(null);         // false (the argument is ignored)
     *
     * // Decoding is therefore performed synchronously
     * String decoded = transcoder.decode(data);   // "Bob"
     * }</pre>
     *
     * @param d the cached data whose asynchronous-decode capability is being queried (ignored;
     *          may be {@code null})
     * @return {@code false} always, indicating synchronous decoding only
     */
    @Override
    public boolean asyncDecode(final CachedData d) {
        return false;
    }

    /**
     * Encodes an object to cached data using Kryo serialization.
     * The object is serialized to a byte array with no flags set (flags = 0). If the serialized
     * payload exceeds the configured maximum size, an {@link IllegalArgumentException} is thrown.
     *
     * <p>This method is thread-safe. The underlying {@link KryoParser} maintains internal pools of
     * Kryo/Output/Input instances guarded by internal locks rather than {@code ThreadLocal}; it is
     * safe for concurrent use, though highly concurrent workloads may contend on the shared pool.
     *
     * <p><b>Implementation Note:</b> The encoding step converts the object graph into a compact
     * binary representation using Kryo's optimized serialization protocol. The resulting byte
     * array is wrapped in a {@link CachedData} with flag value {@code 0}. The maximum size is
     * enforced while writing the payload, so an oversized value need not be fully serialized or
     * copied before rejection. The exception reports the known encoded size or, when streaming
     * stops early, a lower bound on the full size. If a serializer catches the
     * rejection and then fails in another way, that failure is attached to the
     * {@code IllegalArgumentException} as a suppressed exception. Cleanup failures suppressed
     * on wrappers around the rejection are preserved as well. Kryo's intermediate output buffer
     * and allocations made by custom serializers are separate from this encoded-payload limit. The
     * limit is not recorded in the returned {@code CachedData}. For large primitive arrays with a
     * fixed-width stock encoding, the default parser can reserve the exact output size before
     * serialization. Variable-width arrays and custom encodings grow the output as needed.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>();
     *
     * // Encode a simple object
     * CachedData cached = transcoder.encode("John");
     * int flags = cached.getFlags();              // 0 (this transcoder never sets flags)
     * byte[] serialized = cached.getData();       // non-empty Kryo payload (serialized.length > 0)
     * String back = transcoder.decode(cached);    // "John" -- round-trips equal
     *
     * // Encode null is supported: a non-null CachedData is produced...
     * CachedData nullData = transcoder.encode(null);   // never null
     * String none = transcoder.decode(nullData);       // null -- decodes back to null
     *
     * // Encoding past the configured maxSize is rejected
     * KryoTranscoder<String> tiny = new KryoTranscoder<>(8);
     * tiny.encode("payload larger than 8 bytes once Kryo-encoded");   // throws IllegalArgumentException
     * }</pre>
     *
     * @param o the object to encode and serialize (may be {@code null})
     * @return a {@link CachedData} containing the serialized bytes and metadata; never {@code null}
     * @throws IllegalArgumentException if the serialized size exceeds the configured {@code maxSize},
     *         or if the parser's Kryo registrations assign one registration ID to two different classes
     * @throws RuntimeException if a Kryo serializer cannot encode {@code o}; normally a
     *         {@link KryoException}, including for cycles through object fields and for a serializer that
     *         fails with an I/O cause (for example, Kryo's {@code JavaSerializer} meeting a non-serializable field)
     * @throws StackOverflowError if the object graph contains a cycle made only of collections, maps,
     *         or arrays (their serializers do not wrap the overflow)
     * @see #decode(CachedData)
     * @see CachedData
     */
    @Override
    public CachedData encode(final T o) throws IllegalArgumentException, RuntimeException, StackOverflowError {
        // Even an empty array must go through the current serializer on every call.
        return new CachedData(0, encodeStreaming(o), maxSize);
    }

    private byte[] encodeStreaming(final T o) throws IllegalArgumentException, RuntimeException, StackOverflowError {
        final KryoParser parser = parser();
        final SizeLimitedOutputStream output = new SizeLimitedOutputStream(maxSize);
        if (customParser == null && o != null && o.getClass().isArray()) {
            // The stock serializer's size is known. Let Kryo write the actual wire format
            // into one final array, avoiding a second payload-sized copy after chunking.
            output.reserve(CacheKryo.fixedArrayPayloadSize(parser, o, SizeLimitedOutputStream.INITIAL_CHUNK_SIZE));
        }

        try {
            // writeClass=true preserves KryoParser.encode's wire format, while the streaming path
            // stops oversized values before they can grow an unrestricted buffer and a full copy.
            parser.serialize(o, ENCODING_CONFIG, output);
            return output.toByteArray();
        } catch (final RuntimeException e) {
            final IllegalArgumentException sizeFailure = output.sizeFailure;

            // Field serializers can wrap the stream's rejection in a KryoException. Retain the
            // transcoder's IllegalArgumentException contract without changing unrelated failures,
            // and keep a different failure (raised after a serializer swallowed the rejection).
            if (sizeFailure != null) {
                if (e != sizeFailure) {
                    preserveSerializerFailures(sizeFailure, e);
                }
                throw sizeFailure;
            }

            // The streaming overload reports a KryoException that has an IOException cause as an
            // UncheckedIOException. This stream never throws IOException, so the cause came from a
            // serializer (e.g. Java serialization of a non-Serializable field), which encode has
            // always reported as a KryoException.
            if (e instanceof UncheckedIOException && e.getCause() instanceof final IOException cause) {
                // A serializer's try-with-resources can attach close failures to the
                // unchecked wrapper. Keep them when restoring the public Kryo exception.
                final RuntimeException failure = KryoFailures.ofEncode(o, cause);
                for (final Throwable suppressed : e.getSuppressed()) {
                    failure.addSuppressed(suppressed);
                }
                throw failure;
            }

            throw e;
        }
    }

    private static void preserveSerializerFailures(final IllegalArgumentException rejection, final RuntimeException failure) {
        // A serializer can wrap the rejection more than once, with close failures attached at
        // any level. listCauses also stops at cycles in an unrelated serializer failure.
        final List<Throwable> chain = ExceptionUtil.listCauses(failure);
        final int rejectionIndex = chain.indexOf(rejection);
        if (rejectionIndex < 0) {
            rejection.addSuppressed(failure);
            return;
        }

        for (int i = 0; i < rejectionIndex; i++) {
            for (final Throwable suppressed : chain.get(i).getSuppressed()) {
                if (suppressed != rejection) {
                    rejection.addSuppressed(suppressed);
                }
            }
        }
    }

    /**
     * Collects the encoded payload, rejecting a write that would exceed {@code maxSize} before copying it.
     * Kryo hands this stream its whole internal buffer on each flush, so a payload that fits that buffer
     * (the common case) arrives in one write, whose exact-size copy becomes the payload itself. Later
     * writes accumulate into chunks that start at 8 KiB and double up to 1 MiB within the
     * remaining {@code maxSize} budget. A short final flush at a chunk boundary gets an
     * exact-size chunk. The chunks are joined once at the end. For a known primitive array payload
     * size, {@link #reserve(long)} allocates the final array up front.
     */
    private static final class SizeLimitedOutputStream extends OutputStream {
        private static final int INITIAL_CHUNK_SIZE = 8192;
        private static final int MAX_CHUNK_SIZE = 1024 * 1024;

        private final int maxSize;
        private byte[] firstChunk;
        private List<byte[]> fullChunks;
        private byte[] activeChunk;
        private int activeChunkPos;
        private int nextChunkSize = INITIAL_CHUNK_SIZE;
        private int size;
        private IllegalArgumentException sizeFailure;

        SizeLimitedOutputStream(final int maxSize) {
            this.maxSize = maxSize;
        }

        void reserve(final long expectedSize) {
            if (expectedSize > 0) {
                checkSize(expectedSize);
                activeChunk = new byte[(int) expectedSize];
            }
        }

        @Override
        public void write(final int value) {
            checkSize(1);
            // Single-byte writes should grow normally instead of triggering a 1-byte short-tail allocation.
            ensureActiveChunk(1, false);
            activeChunk[activeChunkPos++] = (byte) value;
            size++;
        }

        @Override
        public void write(final byte[] data, final int offset, final int length) {
            Objects.checkFromIndexSize(offset, length, data.length);
            checkSize(length);

            if (length == 0) {
                return;
            }

            if (size == 0 && activeChunk == null) {
                firstChunk = Arrays.copyOfRange(data, offset, offset + length);
                size = length;
                return;
            }

            int srcPos = offset;
            int remaining = length;

            while (remaining > 0) {
                ensureActiveChunk(remaining, true);
                final int toCopy = Math.min(remaining, activeChunk.length - activeChunkPos);
                System.arraycopy(data, srcPos, activeChunk, activeChunkPos, toCopy);
                activeChunkPos += toCopy;
                srcPos += toCopy;
                remaining -= toCopy;
                size += toCopy;
            }
        }

        private void ensureActiveChunk(final int minNeeded, final boolean allowShortTail) {
            if (activeChunk != null && activeChunkPos < activeChunk.length) {
                return;
            }

            if (activeChunk != null) {
                if (fullChunks == null) {
                    fullChunks = new ArrayList<>();
                }

                fullChunks.add(activeChunk);
                // A custom serializer can continue after a short flush. Restart growth for
                // such writes so a few extra bytes don't immediately reserve another MiB.
                nextChunkSize = activeChunk.length < INITIAL_CHUNK_SIZE ? INITIAL_CHUNK_SIZE : Math.min(MAX_CHUNK_SIZE, nextChunkSize << 1);
            }

            // Kryo normally flushes whole 8 KiB buffers followed by one short tail. At a
            // growth boundary even a one-byte tail would otherwise allocate up to 1 MiB.
            final boolean shortTail = allowShortTail && size > 0 && size % INITIAL_CHUNK_SIZE == 0 && minNeeded < INITIAL_CHUNK_SIZE;
            final int target = shortTail ? minNeeded : Math.max(minNeeded, Math.min(nextChunkSize, maxSize - size));
            activeChunk = new byte[target];
            activeChunkPos = 0;
        }

        byte[] toByteArray() {
            // Never publish a partial payload if a custom serializer swallowed a rejected write.
            if (sizeFailure != null) {
                throw sizeFailure;
            }

            if (activeChunk == null) {
                return firstChunk == null ? N.EMPTY_BYTE_ARRAY : firstChunk;
            }

            if (firstChunk == null && fullChunks == null && activeChunkPos == activeChunk.length) {
                return activeChunk;
            }

            final byte[] payload = new byte[size];
            int position = 0;

            if (firstChunk != null) {
                System.arraycopy(firstChunk, 0, payload, 0, firstChunk.length);
                position = firstChunk.length;
            }

            if (fullChunks != null) {
                for (final byte[] chunk : fullChunks) {
                    System.arraycopy(chunk, 0, payload, position, chunk.length);
                    position += chunk.length;
                }
            }

            if (activeChunkPos > 0) {
                System.arraycopy(activeChunk, 0, payload, position, activeChunkPos);
            }

            return payload;
        }

        private void checkSize(final long length) {
            if (sizeFailure == null) {
                if (length <= maxSize - size) {
                    return;
                }
                // A serializer may catch this rejection and keep running. No later write can
                // succeed, so release the accumulated payload before returning control to it.
                firstChunk = null;
                activeChunk = null;
                fullChunks = null;
                // Serialization stops here, so the full size is unknown; report what it reached.
                sizeFailure = new IllegalArgumentException(
                        "Encoded data size (at least " + (size + length) + " bytes) exceeds maxSize (" + maxSize + " bytes)");
                throw sizeFailure;
            }

            // Throw a distinct instance on subsequent writes (e.g. FilterOutputStream.close() flushing
            // in try-with-resources) so primaryException.addSuppressed(closeException) never
            // self-suppresses. It must carry the rejection as its cause: that is how encode recognizes
            // it as a repeat of the rejection (KryoParser's final flush always writes, even after a
            // serializer swallowed the rejection) instead of attaching a copy of the rejection to the
            // rejection itself as a suppressed failure.
            throw new IllegalArgumentException(sizeFailure.getMessage(), sizeFailure);
        }
    }

    /**
     * Decodes cached data back into an object using Kryo deserialization.
     * Reconstructs the original object from its serialized byte-array representation. Supports
     * any object type that Kryo can handle, including complex object graphs with nested
     * structures — but not circular references (see the class-level note:
     * reference tracking is disabled, so cyclic graphs fail at encode time and shared
     * references are duplicated rather than preserved).
     *
     * <p>This method is thread-safe. The underlying {@link KryoParser} maintains internal pools of
     * Kryo/Output/Input instances guarded by internal locks rather than {@code ThreadLocal}; it is
     * safe for concurrent use, though highly concurrent workloads may contend on the shared pool.
     *
     * <p><b>&#9888;&#65039; Class compatibility:</b> The class definitions of the objects being deserialized must be
     * available on the classpath. If the class structure has changed between encoding and decoding
     * (e.g., fields added or removed), deserialization may fail or produce unexpected results.
     * A type may encode successfully yet fail to decode if it lacks a no-argument constructor
     * and no configured serializer provides its instantiation. Custom serializers and class
     * registrations must match those used to encode the entry. Entries marked with non-zero
     * Memcached flags are rejected up front, whereas {@code flags == 0} Kryo payloads carry no
     * format marker. Unflagged foreign bytes can fail to decode or yield an unrelated object.
     * Even a counter's ASCII digits can form a valid Kryo payload with some registrations.
     * Use separate keys for native counters and serialized objects.
     *
     * <p>A class without a registration ID is stored by name, and Kryo looks that name up through the
     * class loader that loaded the Kryo library, not the thread's context class loader. If a container
     * loads Kryo from a parent of the application's class loader, application values can be encoded
     * but not decoded unless their classes are registered. Because a payload can name any class that
     * loader can see, decode only data from trusted writers.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>();
     *
     * // Basic encode-decode cycle
     * CachedData cached = transcoder.encode("Alice");
     * String decoded = transcoder.decode(cached);   // "Alice" -- equal to the encoded value
     *
     * // A null CachedData decodes to null
     * String fromNull = transcoder.decode((CachedData) null);   // null
     *
     * // Zero-length data also decodes to null (the empty-data short-circuit)
     * CachedData empty = new CachedData(0, new byte[0], 100);
     * String fromEmpty = transcoder.decode(empty);   // null
     *
     * // A value that was encoded as null decodes back to null
     * CachedData nullCached = transcoder.encode(null);
     * String nullDecoded = transcoder.decode(nullCached);   // null
     * }</pre>
     *
     * @param d the cached data to decode and deserialize; if {@code null}, {@code null} is returned
     * @return the deserialized object of type {@code T}, or {@code null} if {@code d} is
     *         {@code null}, its data is empty (with {@code flags == 0}), or {@code null} was originally encoded
     * @throws IllegalArgumentException if the payload exceeds {@link #getMaxSize()} or the parser's
     *         Kryo registrations assign one registration ID to two different classes
     * @throws RuntimeException if the payload carries non-zero Memcached flags (e.g. an entry written
     *         with Java serialization, GZIP compression, or primitive packing by another transcoder,
     *         including zero-length packed values), is corrupt or truncated,
     *         uses an unavailable or incompatible class, or was not written with compatible Kryo serializers
     *         (for example, a counter's ASCII digits); normally a {@link KryoException}. A
     *         {@link NoClassDefFoundError}, a bare {@link IncompatibleClassChangeError}, or an
     *         {@link InstantiationError} raised while decoding is converted to a {@code KryoException} with
     *         that error as its cause: foreign bytes, a missing payload class, and an incompatibly changed
     *         application class can raise those errors. The other {@code IncompatibleClassChangeError}
     *         subclasses (such as {@link NoSuchMethodError}), which only an application class incompatibility
     *         raises, propagate unchanged.
     * @see #encode(Object)
     * @see CachedData#getData()
     */
    @MayReturnNull
    @Override
    public T decode(final CachedData d) throws IllegalArgumentException, RuntimeException {
        if (d == null) {
            return null;
        }

        // encode() always writes flags = 0; reject entries marked with non-zero flags (such as
        // SpyMemcached SerializingTranscoder's serialized/compressed/primitive entries, including
        // zero-length packed 0 / byte[0] payloads) before the empty-data short-circuit or Kryo decode.
        if (d.getFlags() != 0) {
            throw KryoFailures.ofUnsupportedFlags(d.getFlags());
        }

        final byte[] data = d.getData();
        if (data == null || data.length == 0) {
            return null;
        }

        // Direct callers can supply CachedData created with a larger limit than this reader's.
        if (data.length > maxSize) {
            throw new IllegalArgumentException("Encoded data size (" + data.length + " bytes) exceeds maxSize (" + maxSize + " bytes)");
        }

        return CacheKryo.decode(parser(), data, "a compatible KryoTranscoder");
    }

    /**
     * Keep references to the optional exception type out of the verifier's path when loading
     * this transcoder. Without Kryo, construction can then report the missing dependency.
     */
    private static final class KryoFailures {
        private KryoFailures() {
        }

        static RuntimeException ofEncode(final Object value, final IOException cause) {
            return new KryoException("A Kryo serializer failed with an I/O error while encoding a value of type "
                    + (value == null ? "null" : value.getClass().getName()) + ": " + cause, cause);
        }

        static RuntimeException ofUnsupportedFlags(final int flags) {
            return new KryoException("Cannot decode CachedData with unsupported flags (" + flags + "): KryoTranscoder only decodes entries with flags == 0");
        }
    }

    /**
     * Returns the maximum allowed size, in bytes, for cached objects.
     * Both {@link #encode(Object)} and {@link #decode(CachedData)} reject payloads larger
     * than this limit with an {@link IllegalArgumentException}.
     * This limit applies to encoded bytes. It does not bound the size of the decoded object graph.
     *
     * <p>The returned value is fixed at construction time. It lets callers query the size limit
     * and decide whether to attempt caching particular objects.
     *
     * <p>SpyMemcached also applies this limit to entries it reads: it wraps each received payload
     * in a {@link CachedData} bounded by this value before {@link #decode(CachedData)} is called.
     * A stored entry larger than this limit (for example, one written by a client configured with
     * a larger limit) is therefore rejected on SpyMemcached's I/O thread, which treats the
     * rejection as a connection error, and the read does not return the value.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KryoTranscoder<String> transcoder = new KryoTranscoder<>(1024 * 1024);
     *
     * // Query the configured max size
     * int maxSize = transcoder.getMaxSize();   // 1048576 (1MB) -- the value passed to the constructor
     *
     * // A default transcoder reports CachedData.MAX_SIZE
     * int defaultMax = new KryoTranscoder<String>().getMaxSize();   // CachedData.MAX_SIZE
     *
     * // Compare transcoders
     * KryoTranscoder<String> smallTranscoder = new KryoTranscoder<>(512 * 1024);
     * KryoTranscoder<String> largeTranscoder = new KryoTranscoder<>(2 * 1024 * 1024);
     * int small = smallTranscoder.getMaxSize();   // 524288 (512KB)
     * int large = largeTranscoder.getMaxSize();   // 2097152 (2MB)
     * int diff = large - small;                   // 1572864
     * }</pre>
     *
     * @return the maximum size, in bytes, for objects that can be cached
     * @see #encode(Object)
     * @see CachedData#MAX_SIZE
     */
    @Override
    public int getMaxSize() {
        return maxSize;
    }
}
