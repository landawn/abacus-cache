/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.OutputStream;
import java.io.Serializable;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.serializers.JavaSerializer;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.KryoSerConfig;
import com.landawn.abacus.parser.ParserFactory;
import com.sun.management.ThreadMXBean;

import net.spy.memcached.CachedData;

class KryoTranscoderTest {

    @Nested
    class Construction {

        @Test
        void missingKryoIsAnActionableConfigurationFailure() {
            try (MockedStatic<ParserFactory> parsers = Mockito.mockStatic(ParserFactory.class)) {
                parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
                final IllegalStateException failure = assertThrows(IllegalStateException.class, KryoTranscoder::new);
                assertTrue(failure.getMessage().contains("Kryo is required"));
                assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(0));
            }
        }

        @Test
        void missingKryoStillProducesActionableErrorsOnRepeatedConstruction() throws Exception {
            final ClassLoader loader = new IsolatedCacheClassLoader(false);
            final Class<?> type = Class.forName(KryoTranscoder.class.getName(), false, loader);
            final Constructor<?> defaultConstructor = type.getConstructor();
            final Constructor<?> sizedConstructor = type.getConstructor(int.class);

            for (int attempt = 0; attempt < 2; attempt++) {
                final InvocationTargetException defaultFailure = assertThrows(InvocationTargetException.class, defaultConstructor::newInstance);
                assertEquals(IllegalStateException.class, defaultFailure.getCause().getClass());
                assertTrue(defaultFailure.getCause().getMessage().contains("com.esotericsoftware:kryo"));
                final InvocationTargetException sizedFailure = assertThrows(InvocationTargetException.class, () -> sizedConstructor.newInstance(64));
                assertEquals(IllegalStateException.class, sizedFailure.getCause().getClass());
                final InvocationTargetException invalidSize = assertThrows(InvocationTargetException.class, () -> sizedConstructor.newInstance(0));
                assertEquals(IllegalArgumentException.class, invalidSize.getCause().getClass());
            }
        }

        @Test
        void unusedTranscodersAndEmptyReadsSkipTheSharedRegistrationCheck() {
            try (MockedStatic<CacheKryo> codecs = Mockito.mockStatic(CacheKryo.class, Mockito.CALLS_REAL_METHODS)) {
                final KryoTranscoder<String> transcoder = new KryoTranscoder<>();
                assertNull(transcoder.decode(null));
                assertNull(transcoder.decode(new CachedData(0, new byte[0], 100)));
                codecs.verifyNoInteractions();

                final CachedData value = transcoder.encode("cached");
                assertEquals("cached", transcoder.decode(value));
                codecs.verify(CacheKryo::sharedParser, Mockito.times(2));
            }
        }

        @Test
        void constructorDefaultUsesDefaultMaxSize() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            assertEquals(CachedData.MAX_SIZE, tx.getMaxSize());
        }

        @ParameterizedTest
        @ValueSource(ints = { 0, -1 })
        void constructorRejectsNonPositiveMaxSize(final int maxSize) {
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<String>(maxSize));
        }

        @Test
        void constructorWithMaxSize() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>(2048);
            assertEquals(2048, tx.getMaxSize());
        }

        /** The caller-supplied-parser constructors: round-trip through a custom parser, and null rejection. */
        @Test
        void constructorCustomParser() {
            final KryoParser parser = ParserFactory.createKryoParser();

            final KryoTranscoder<String> defaultSize = new KryoTranscoder<>(parser);
            assertEquals(CachedData.MAX_SIZE, defaultSize.getMaxSize());
            assertEquals("round-trip", defaultSize.decode(defaultSize.encode("round-trip")));

            final KryoTranscoder<String> customSize = new KryoTranscoder<>(1024, parser);
            assertEquals(1024, customSize.getMaxSize());
            assertEquals("round-trip", customSize.decode(customSize.encode("round-trip")));

            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<String>((KryoParser) null));
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<String>(1024, null));
        }
    }

    @Nested
    class AsyncDecode {

        @Test
        void asyncDecodeAlwaysFalse() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            assertFalse(tx.asyncDecode(null));
            assertFalse(tx.asyncDecode(new CachedData(0, new byte[0], 100)));
        }
    }

    @Nested
    class Encoding {

        @Test
        void encodeRoundTrip() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            final CachedData cd = tx.encode("hello");
            assertNotNull(cd);
            assertEquals(0, cd.getFlags());
            final String decoded = tx.decode(cd);
            assertEquals("hello", decoded);
        }

        @Test
        void encodeRoundTripComplexObject() {
            final KryoTranscoder<Object> tx = new KryoTranscoder<>();
            final HashMap<String, Integer> map = new HashMap<>();
            map.put("a", 1);
            map.put("b", 2);
            final CachedData cd = tx.encode(map);
            assertNotNull(cd);
            final Object decoded = tx.decode(cd);
            assertTrue(decoded instanceof Map);
            @SuppressWarnings("unchecked")
            final Map<String, Integer> roundTrip = (Map<String, Integer>) decoded;
            assertEquals(Integer.valueOf(1), roundTrip.get("a"));
            assertEquals(Integer.valueOf(2), roundTrip.get("b"));
        }

        /**
         * Round-trip regression for encoding {@code null}.
         *
         * <p>{@code encode(null)} must produce a non-null {@link CachedData} backed by a non-empty
         * byte array (Kryo writes a class/null marker, so the payload is never empty), and decoding
         * that payload must yield {@code null}. This pins the encode/decode symmetry for the null
         * value and confirms the produced payload is distinct from the empty-data short-circuit in
         * {@link KryoTranscoder#decode(CachedData)}.
         */
        @Test
        void encodeNullValueProducesNonEmptyDecodableToNull() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            final CachedData cd = tx.encode(null);
            assertNotNull(cd);
            assertNotNull(cd.getData());
            assertTrue(cd.getData().length > 0);
            assertNull(tx.decode(cd));
        }

        @Test
        void bodylessSerializerMayKeepTheClassTagButCannotEraseIt() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final ChunkedPayload discarded = new ChunkedPayload();
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload value) {
                    if (value == discarded) {
                        output.setPosition(0); // A serializer rewinding the output also discards Kryo's class tag.
                    }
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    return new ChunkedPayload();
                }
            }, 50_001);

            final KryoTranscoder<ChunkedPayload> codec = new KryoTranscoder<>(parser);
            final KryoException error = assertThrows(KryoException.class, () -> codec.encode(discarded));
            assertTrue(error.getMessage().contains("empty payload"));
            // An object with no fields needs only its class tag. The same parser must still handle it.
            assertNotNull(codec.decode(codec.encode(new ChunkedPayload())));
            assertNull(codec.decode(new CachedData(0, new byte[0], 1)));
        }

        @Test
        void defaultParserPreservesTimestampPrecisionAndUuidsAtAnyDepth() {
            final KryoTranscoder<Object> transcoder = new KryoTranscoder<>();
            final UUID id = UUID.fromString("01234567-89ab-cdef-8123-456789abcdef");
            assertEquals(id, transcoder.decode(transcoder.encode(id)));

            for (final Instant instant : List.of(Instant.EPOCH, Instant.ofEpochSecond(0, 1), Instant.ofEpochSecond(-1, 999_999_999),
                    Instant.ofEpochSecond(1_800_000_000, 123_456_789))) {
                final Timestamp timestamp = Timestamp.from(instant);
                assertEquals(timestamp, transcoder.decode(transcoder.encode(timestamp)));
                final Object[] values = { timestamp, id, "after" };
                assertArrayEquals(values, (Object[]) transcoder.decode(transcoder.encode(values)));
            }
        }

        @Test
        void defaultParserReadsLegacyMillisecondTimestampsWithoutConsumingTheNextField() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final KryoTranscoder<Object> configured = new KryoTranscoder<>(parser);
            final KryoTranscoder<Object> defaults = new KryoTranscoder<>();

            for (final long millis : new long[] { -1, 0, 128, 1_800_000_000_123L }) {
                final Object[] values = { new Timestamp(millis), "after" };
                final byte[] bytes = parser.encode(values);
                assertArrayEquals(bytes, defaults.encode(values).getData());
                assertArrayEquals(values, (Object[]) defaults.decode(new CachedData(0, bytes, CachedData.MAX_SIZE)));
            }

            // A supplied parser must keep its chosen format, even where the cache default differs.
            final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-1, 999_999_999));
            assertArrayEquals(parser.encode(precise), configured.encode(precise).getData());
        }

        @Test
        void encodedBytesRemainCompatibleWithTheConfiguredParser() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final KryoTranscoder<Object> transcoder = new KryoTranscoder<>(parser);
            final HashMap<String, Object> map = new HashMap<>();
            map.put("number", 42L);
            map.put("unicode", "cache \uD83D\uDE03 \u4E2D");
            final List<Object> values = Arrays.asList(null, "text", "\uD83D\uDE03\u4E2D", 42L, new byte[0], new byte[16_500],
                    new int[] { Integer.MIN_VALUE, 0, Integer.MAX_VALUE }, map);

            for (final Object value : values) {
                final byte[] originalFormat = parser.encode(value);
                final CachedData encoded = transcoder.encode(value);
                assertEquals(0, encoded.getFlags());
                assertArrayEquals(originalFormat, encoded.getData());
                assertArrayEquals(originalFormat, parser.encode(transcoder.decode(encoded)));
            }
        }

        /**
         * A payload larger than Kryo's internal output buffer reaches the size-limited stream in several
         * writes, which encode must join in order. Non-uniform content catches misplaced chunks that a
         * zero-filled array would hide.
         */
        @Test
        void multiWritePayloadsAreJoinedInOrderUpToTheExactLimit() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final byte[] bytes = new byte[40_000];
            new Random(42).nextBytes(bytes);
            final StringBuilder text = new StringBuilder();
            for (int i = 0; text.length() < 30_000; i++) {
                text.append(i).append(',');
            }

            for (final Object value : List.of(bytes, text.toString())) {
                final byte[] originalFormat = parser.encode(value);
                assertTrue(originalFormat.length > 16_384, "must span several Kryo buffer flushes");

                final KryoTranscoder<Object> exactFit = new KryoTranscoder<>(originalFormat.length, parser);
                assertArrayEquals(originalFormat, exactFit.encode(value).getData());
                assertArrayEquals(originalFormat, parser.encode(exactFit.decode(exactFit.encode(value))));
                assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(originalFormat.length - 1, parser).encode(value));
            }
        }

        @ParameterizedTest
        @ValueSource(ints = { 0, 126, 127, 8191, 8192, 16_382, 16_383, 2_097_150, 2_097_151 })
        void defaultByteArrayEncodingUsesTheParserFormatAtLengthBoundaries(final int length) {
            final KryoParser parser = ParserFactory.createKryoParser();
            final byte[] value = new byte[length];
            new Random(length).nextBytes(value);
            final byte[] expected = parser.encode(value);
            final KryoTranscoder<byte[]> exact = new KryoTranscoder<>(expected.length);
            final CachedData encoded = exact.encode(value);
            assertArrayEquals(expected, encoded.getData());
            assertArrayEquals(value, exact.decode(encoded));
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<byte[]>(expected.length - 1).encode(value));
        }

        @Test
        void nestedSerializationKeepsItsOwnOutputAndDoesNotOverwriteTheOuterStream() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final KryoTranscoder<Object> codec = new KryoTranscoder<>(parser);
            final byte[] outer = new byte[16_384];
            new Random(41).nextBytes(outer);
            final byte[] inner = new byte[32_768];
            new Random(42).nextBytes(inner);
            final AtomicReference<CachedData> nested = new AtomicReference<>();
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload value) {
                    output.writeBytes(outer);
                    nested.set(codec.encode(inner));
                    output.writeBytes(outer);
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    assertArrayEquals(outer, input.readBytes(outer.length));
                    assertArrayEquals(outer, input.readBytes(outer.length));
                    return new ChunkedPayload();
                }
            }, 50_001);

            assertInstanceOf(ChunkedPayload.class, codec.decode(codec.encode(new ChunkedPayload())));
            assertArrayEquals(inner, (byte[]) codec.decode(nested.get()));
        }

        @Test
        void primitiveArrayEncodingsRetainTheWireFormatAndRespectExactLimits() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final int length = 16_383; // length + 1 needs a third varint byte
            final boolean[] booleans = new boolean[length];
            final char[] chars = new char[length];
            final short[] shorts = new short[length];
            final float[] floats = new float[length];
            final double[] doubles = new double[length];
            for (int i = 0; i < length; i++) {
                booleans[i] = i % 3 == 0;
                chars[i] = (char) i;
                shorts[i] = (short) -i;
                floats[i] = i * 0.5f;
                doubles[i] = i * 0.25;
            }
            // Zero-filled int and long arrays are variable-width and fit in much less than their native sizes.
            for (final Object value : List.of(booleans, chars, shorts, floats, doubles, new int[length], new long[length])) {
                final byte[] expected = parser.encode(value);
                final int reservation = value instanceof int[] || value instanceof long[] ? 0 : expected.length;
                assertEquals(reservation, CacheKryo.fixedArrayPayloadSize(parser, value, 8192));
                final KryoTranscoder<Object> exact = new KryoTranscoder<>(expected.length);
                final CachedData encoded = exact.encode(value);
                assertArrayEquals(expected, encoded.getData());
                assertArrayEquals(expected, parser.encode(exact.decode(encoded)));
                assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(expected.length - 1).encode(value));
            }
        }

        @Test
        void largeFixedWidthArraysAllocateOnlyOnePayloadAndRejectOversizeBeforeCopying() {
            final var platform = ManagementFactory.getThreadMXBean();
            assumeTrue(platform instanceof ThreadMXBean);
            final ThreadMXBean allocations = (ThreadMXBean) platform;
            assumeTrue(allocations.isThreadAllocatedMemorySupported() && allocations.isThreadAllocatedMemoryEnabled());

            final int bytes = 2 * 1024 * 1024;
            assertSingleAllocation(allocations, new byte[bytes]);
            assertSingleAllocation(allocations, new double[bytes / Double.BYTES]);
        }

        @Test
        void emptyByteArrayEncodingsAreIndependentAndEnforceMaxSize() {
            final KryoTranscoder<Object> tx = new KryoTranscoder<>();
            final CachedData first = tx.encode(new byte[0]);
            final byte[] expected = first.getData().clone();
            // Mutating one caller's bytes must not change subsequent encodings.
            if (first.getData().length > 0) {
                first.getData()[0] ^= (byte) 0xFF;
            }

            final CachedData second = tx.encode(new byte[0]);
            assertArrayEquals(expected, second.getData());
            final Object decoded = tx.decode(second);
            assertInstanceOf(byte[].class, decoded);
            assertEquals(0, ((byte[]) decoded).length);

            // A transcoder whose maxSize is smaller than the encoded empty byte[] must still reject it.
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(1).encode(new byte[0]));
        }

        @Test
        void defaultTranscoderHonorsGlobalByteArraySerializerEvenForEmptyArrays() throws ReflectiveOperationException {
            runIsolated(ByteArrayRegistrationChecks.class);
        }

        @Test
        void existingTranscoderRechecksTheByteArraySerializerAfterRegistrationChanges() throws ReflectiveOperationException {
            runIsolated(LateByteArrayRegistrationChecks.class);
        }

        private void assertSingleAllocation(final ThreadMXBean allocations, final Object value) {
            final KryoTranscoder<Object> writer = new KryoTranscoder<>();
            final int encodedSize = writer.encode(value).getData().length;
            final KryoTranscoder<Object> tooSmall = new KryoTranscoder<>(encodedSize - 1);
            assertThrows(IllegalArgumentException.class, () -> tooSmall.encode(value));
            long accepted = Long.MAX_VALUE;
            long rejected = Long.MAX_VALUE;
            for (int sample = 0; sample < 3; sample++) {
                final long before = allocations.getCurrentThreadAllocatedBytes();
                assertEquals(encodedSize, writer.encode(value).getData().length);
                final long middle = allocations.getCurrentThreadAllocatedBytes();
                assertThrows(IllegalArgumentException.class, () -> tooSmall.encode(value));
                final long after = allocations.getCurrentThreadAllocatedBytes();
                accepted = Math.min(accepted, middle - before);
                rejected = Math.min(rejected, after - middle);
            }
            assertTrue(accepted < encodedSize + 128_000, "allocated " + accepted + " bytes for a " + encodedSize + "-byte payload");
            assertTrue(rejected < 128_000, "allocated " + rejected + " bytes for an oversized payload");
        }
    }

    @Nested
    class EncodingLimits {

        @Test
        void customSerializerBytesAndExactSizeBoundaryArePreserved() {
            final KryoParser parser = ParserFactory.createKryoParser();
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[16_500]);
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    input.readBytes(16_500);
                    return new ChunkedPayload();
                }
            }, 50_001);
            final ChunkedPayload value = new ChunkedPayload();
            final byte[] originalFormat = parser.encode(value);
            final KryoTranscoder<ChunkedPayload> exactFit = new KryoTranscoder<>(originalFormat.length, parser);

            assertArrayEquals(originalFormat, exactFit.encode(value).getData());
            assertArrayEquals(originalFormat, parser.encode(exactFit.decode(exactFit.encode(value))));
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(originalFormat.length - 1, parser).encode(value));
        }

        /**
         * Boundary regression for the {@code encoded.length > maxSize} size check.
         *
         * <p>The size limit must be enforced with a strictly-greater comparison: a payload whose
         * serialized length is exactly {@code maxSize} must be accepted, while a payload one byte
         * larger than the limit must be rejected. This guards against an off-by-one regression
         * (e.g. switching the comparison to {@code >=}) that would wrongly reject exact-fit payloads,
         * and keeps the wrapper's check consistent with {@link CachedData}'s own
         * {@code data.length > maxSize} validation.
         */
        @Test
        void encodeBoundaryExactMaxSizeAccepted() {
            final String value = "boundary-check-payload";

            // Measure the exact serialized length using a generous transcoder.
            final int exactLength = new KryoTranscoder<String>().encode(value).getData().length;

            // maxSize == serialized length: must be accepted (length is not > maxSize).
            final KryoTranscoder<String> exactFit = new KryoTranscoder<>(exactLength);
            final CachedData cd = exactFit.encode(value);
            assertNotNull(cd);
            assertEquals(exactLength, cd.getData().length);
            assertEquals(value, exactFit.decode(cd));

            // maxSize == serialized length - 1: must be rejected (length is > maxSize).
            final KryoTranscoder<String> tooSmall = new KryoTranscoder<>(exactLength - 1);
            assertThrows(IllegalArgumentException.class, () -> tooSmall.encode(value));
        }

        @Test
        void nestedOversizedPayloadAbortsEarlyAndReportsSizeReachedAndLimit() {
            final AtomicInteger chunksWritten = new AtomicInteger();
            final KryoTranscoder<Object> transcoder = new KryoTranscoder<>(64, chunkedParser(chunksWritten));

            // The holder's field serializer wraps the rejection in a KryoException before encode unwraps it.
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> transcoder.encode(new PayloadHolder()));
            assertTrue(chunksWritten.get() < ChunkedPayload.CHUNKS, "Kryo's field-serializer exception wrapping must not disable early size enforcement");
            final Matcher matcher = Pattern.compile("Encoded data size \\(at least (\\d+) bytes\\) exceeds maxSize \\(64 bytes\\)").matcher(e.getMessage());
            assertTrue(matcher.matches(), e.getMessage());
            assertTrue(Long.parseLong(matcher.group(1)) > 64, e.getMessage());
            assertEquals(0, e.getSuppressed().length, "a wrapped rejection must not be suppressed into itself");
        }

        @Test
        void oversizedPayloadStopsSerializationBeforeTheWholeValueIsWritten() {
            final AtomicInteger chunksWritten = new AtomicInteger();
            final KryoParser parser = chunkedParser(chunksWritten);
            final KryoTranscoder<Object> transcoder = new KryoTranscoder<>(64, parser);

            assertThrows(IllegalArgumentException.class, () -> transcoder.encode(new ChunkedPayload()));
            assertTrue(chunksWritten.get() < ChunkedPayload.CHUNKS,
                    "The size limit must abort serialization instead of first allocating the complete oversized payload");
            assertEquals("usable after a rejected entry", transcoder.decode(transcoder.encode("usable after a rejected entry")));
        }

        @Test
        void serializerCannotTurnARejectedWriteIntoASuccessfulTruncatedEntry() {
            final KryoParser parser = ParserFactory.createKryoParser();
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[128]);
                    try {
                        output.flush();
                    } catch (final RuntimeException ignored) {
                        // A custom serializer may catch an output failure; the transcoder must still reject the entry.
                        output.setPosition(0);
                    }
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new KryoTranscoder<>(64, parser).encode(new ChunkedPayload()));
            // Regression: the write after the swallowed rejection (KryoParser's final flush) threw a
            // cause-less copy of the rejection, which encode attached to the rejection as suppressed.
            assertEquals(0, e.getSuppressed().length, Arrays.toString(e.getSuppressed()));
        }
    }

    @Nested
    class SerializerFailures {

        /** Object-array cycles use Kryo's array serializer, which does not wrap the stack overflow. */
        @Test
        void encodeSelfReferentialObjectArrayPropagatesStackOverflowError() {
            final KryoTranscoder<Object> tx = new KryoTranscoder<>(ParserFactory.createKryoParser());
            final Object[] cycle = new Object[1];
            cycle[0] = cycle;

            assertThrows(StackOverflowError.class, () -> tx.encode(cycle));
        }

        @Test
        void nullValueIoFailureRetainsItsCauseAndDescriptiveType() throws Exception {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            final IOException failure = new IOException("serializer I/O failed");
            final UncheckedIOException wrapper = new UncheckedIOException(failure);
            final IOException cleanup = new IOException("serializer close failed");
            wrapper.addSuppressed(cleanup);
            Mockito.doThrow(wrapper)
                    .when(parser)
                    .serialize(ArgumentMatchers.isNull(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));
            final KryoException error = assertThrows(KryoException.class, () -> new KryoTranscoder<>(parser).encode(null));
            assertSame(failure, error.getCause());
            assertArrayEquals(new Throwable[] { cleanup }, error.getSuppressed());
            assertTrue(error.getMessage().contains("type null"));
        }

        @Test
        void uncheckedIoExceptionWithoutIoCausePropagatesUnchanged() {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            final UncheckedIOException withoutIoCause = Mockito.mock(UncheckedIOException.class);
            Mockito.doThrow(withoutIoCause)
                    .when(parser)
                    .serialize(ArgumentMatchers.any(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));

            assertSame(withoutIoCause, assertThrows(UncheckedIOException.class, () -> new KryoTranscoder<>(parser).encode("value")));
        }

        @Test
        void serializerIoFailureIsStillReportedAsKryoException() {
            final KryoParser parser = ParserFactory.createKryoParser();
            parser.register(JavaSerializedHolder.class, new JavaSerializer(), 50_002);

            final KryoException e = assertThrows(KryoException.class, () -> new KryoTranscoder<>(parser).encode(new JavaSerializedHolder()));
            assertInstanceOf(NotSerializableException.class, e.getCause());
            assertTrue(e.getMessage().contains(JavaSerializedHolder.class.getName()), e.getMessage());
        }

        @Test
        void unrelatedSerializerFailureKeepsItsIdentity() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final IllegalStateException failure = new IllegalStateException("serializer failure");
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    throw failure;
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            assertSame(failure, assertThrows(IllegalStateException.class, () -> new KryoTranscoder<>(parser).encode(new ChunkedPayload())));
        }

        @Test
        void failureAfterASwallowedRejectionIsKeptAsSuppressed() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final IllegalStateException later = new IllegalStateException("later serializer failure");
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[128]);
                    try {
                        output.flush();
                    } catch (final RuntimeException ignored) {
                        // Swallow the rejection, then fail in an unrelated way.
                    }
                    throw later;
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new KryoTranscoder<>(64, parser).encode(new ChunkedPayload()));
            assertArrayEquals(new Throwable[] { later }, e.getSuppressed());
        }

        /**
         * When a serializer wraps the stream's rejection, encode throws the rejection in place of the
         * wrapper and carries over the wrapper's suppressed failures (e.g. a close failure).
         */
        @Test
        void wrappedRejectionCarriesTheWrappersSuppressedFailures() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final IllegalStateException closeFailure = new IllegalStateException("close failure");
            final IllegalStateException outerFailure = new IllegalStateException("outer cleanup failure");
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[128]);
                    try {
                        output.flush();
                    } catch (final RuntimeException rejection) {
                        final KryoException wrapper = new KryoException(rejection);
                        // A cleanup retry can report the original rejection again. Unwrapping must skip that reference.
                        wrapper.addSuppressed(rejection);
                        wrapper.addSuppressed(closeFailure);
                        final KryoException outer = new KryoException(wrapper);
                        outer.addSuppressed(outerFailure);
                        throw outer;
                    }
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new KryoTranscoder<>(64, parser).encode(new ChunkedPayload()));
            assertArrayEquals(new Throwable[] { outerFailure, closeFailure }, e.getSuppressed());
        }

        /**
         * When the stream's rejection itself propagates (no Kryo wrapper), each failure already
         * suppressed on it (e.g. a close failure attached by try-with-resources) appears exactly once.
         */
        @Test
        void unwrappedRejectionKeepsEachOfItsSuppressedFailuresOnce() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final IllegalStateException closeFailure = new IllegalStateException("close failure");
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[128]);
                    try {
                        output.flush();
                    } catch (final RuntimeException rejection) {
                        rejection.addSuppressed(closeFailure); // as try-with-resources does with a failing close()
                        throw rejection;
                    }
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new KryoTranscoder<>(64, parser).encode(new ChunkedPayload()));
            assertArrayEquals(new Throwable[] { closeFailure }, e.getSuppressed());
        }

        /**
         * {@link Throwable#initCause} rejects only self-causation, so a cause chain can be cyclic
         * (A -> B -> A). The size-failure cause check used to walk {@code getCause()} without a cycle
         * guard and spun forever on such a failure thrown after a swallowed rejection.
         */
        @Test
        void cyclicCauseChainAfterASwallowedRejectionDoesNotHangEncode() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final IllegalStateException later = new IllegalStateException("later serializer failure");
            final IllegalStateException cause = new IllegalStateException("cause", later);
            later.initCause(cause);
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeBytes(new byte[128]);
                    try {
                        output.flush();
                    } catch (final RuntimeException ignored) {
                        // Swallow the rejection, then fail with a cyclic cause chain.
                    }
                    throw later;
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    throw new UnsupportedOperationException();
                }
            }, 50_001);

            final IllegalArgumentException e = assertTimeoutPreemptively(Duration.ofSeconds(10),
                    () -> assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(64, parser).encode(new ChunkedPayload())));
            assertArrayEquals(new Throwable[] { later }, e.getSuppressed());
        }

        @Test
        void serializerReturningAfterItCatchesTheFirstSizeRejectionDoesNotPublishPartialBytes() throws Exception {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            final AtomicReference<IllegalArgumentException> rejected = new AtomicReference<>();
            Mockito.doAnswer(invocation -> {
                final OutputStream output = invocation.getArgument(2);
                output.write(new byte[] { 1, 2 });
                rejected.set(assertThrows(IllegalArgumentException.class, () -> output.write(3)));
                return null;
            }).when(parser).serialize(ArgumentMatchers.any(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));

            assertSame(assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(2, parser).encode("value")), rejected.get());
        }
    }

    @Nested
    class OutputBufferGrowth {

        @Test
        void filterOutputStreamInTryWithResourcesDoesNotSelfSuppressOnSizeRejection() throws Exception {
            final OutputStream underlying = newSizeLimitedOutputStream(16);

            final IllegalArgumentException primary = assertThrows(IllegalArgumentException.class, () -> {
                try (BufferedOutputStream buffered = new BufferedOutputStream(underlying, 8)) {
                    buffered.write(new byte[12]); // flushes 12 bytes (fits in 16)
                    buffered.write(new byte[6]); // buffered locally (6 <= 8)
                    buffered.write(new byte[10]); // flushes 6 (12 + 6 = 18 > 16 -> throws sizeFailure), then close() flushes again!
                }
            });

            assertTrue(primary.getMessage().contains("exceeds maxSize (16 bytes)"), primary.getMessage());
            assertEquals(1, primary.getSuppressed().length, "close() flush failure must be attached cleanly without self-suppression");
        }

        @Test
        void singleByteWritesAndGrowingChunksJoinAccuratelyUpToExactMaxSize() throws Exception {
            final byte[] expected = new byte[25_000];
            new Random(7).nextBytes(expected);

            final OutputStream stream = newSizeLimitedOutputStream(expected.length);
            assertArrayEquals(new byte[0], toByteArray(stream));
            // Mix single-byte writes and multi-chunk writes across growing chunk boundaries.
            for (int i = 0; i < 100; i++) {
                stream.write(expected[i] & 0xFF);
            }
            assertArrayEquals(Arrays.copyOf(expected, 100), toByteArray(stream), "only the written part of the chunk belongs to the payload");
            for (int pos = 100; pos < expected.length; pos += 4096) {
                stream.write(expected, pos, Math.min(4096, expected.length - pos));
            }
            assertArrayEquals(expected, toByteArray(stream));

            // One extra byte past maxSize must be rejected.
            assertThrows(IllegalArgumentException.class, () -> stream.write(1));
            assertNull(activeChunk(stream), "A rejected payload must release its chunks even if a serializer ignores the failure");
            assertThrows(IllegalArgumentException.class, () -> stream.write(2));

            // A single multi-chunk write after an initial byte write must cap the newly allocated
            // activeChunk at the exact remaining budget (10_000 - 8192 = 1808) rather than over-allocating.
            final byte[] tenK = new byte[10_000];
            new Random(11).nextBytes(tenK);
            final OutputStream cappedStream = newSizeLimitedOutputStream(tenK.length);
            cappedStream.write(tenK[0] & 0xFF);
            cappedStream.write(tenK, 1, tenK.length - 1);
            assertEquals(1808, activeChunk(cappedStream).length);
            assertArrayEquals(tenK, toByteArray(cappedStream));
        }

        @Test
        void shortFlushAtAGrowthBoundaryDoesNotReserveAnotherMegabyte() throws Exception {
            final int boundary = 1024 * 1024;
            final byte[] bytes = new byte[boundary + 3];
            new Random(9).nextBytes(bytes);
            final KryoParser parser = Mockito.mock(KryoParser.class);
            Mockito.doAnswer(invocation -> {
                final OutputStream stream = invocation.getArgument(2);
                for (int offset = 0; offset < boundary; offset += 8192) {
                    stream.write(bytes, offset, 8192);
                }

                stream.write(bytes, boundary, 2);
                assertEquals(2, activeChunk(stream).length);
                // A custom serializer can flush early and then continue.
                stream.write(bytes[boundary + 2]);
                assertTrue(activeChunk(stream).length <= 8192);
                return null;
            }).when(parser).serialize(ArgumentMatchers.any(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));

            assertArrayEquals(bytes, new KryoTranscoder<>(parser).encode("value").getData());
        }

        @Test
        void singleByteSerializerWritesRespectTheExactSizeLimit() throws Exception {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            Mockito.doAnswer(invocation -> {
                final OutputStream output = invocation.getArgument(2);
                output.write(1);
                output.write(2);
                output.write(3);
                return null;
            }).when(parser).serialize(ArgumentMatchers.any(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));
            assertArrayEquals(new byte[] { 1, 2, 3 }, new KryoTranscoder<>(3, parser).encode("value").getData());
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<>(2, parser).encode("value"));
        }

        @Test
        void zeroLengthSerializerWritesLeaveThePayloadAndSizeBudgetUnchanged() throws Exception {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            Mockito.doAnswer(invocation -> {
                final OutputStream output = invocation.getArgument(2);
                final byte[] data = { 1, 2, 3 };
                output.write(data, 0, 0);
                output.write(data, 0, data.length);
                output.write(data, data.length, 0);
                return null;
            }).when(parser).serialize(ArgumentMatchers.any(), ArgumentMatchers.any(KryoSerConfig.class), ArgumentMatchers.any(OutputStream.class));

            assertArrayEquals(new byte[] { 1, 2, 3 }, new KryoTranscoder<>(3, parser).encode("value").getData());
        }

        @Test
        void singleByteWritesAtChunkBoundaryGrowNormallyInsteadOfAllocatingOneByteChunk() throws Exception {
            final OutputStream out = newSizeLimitedOutputStream(32_768);
            for (int i = 0; i < 8_193; i++) {
                out.write(i & 0xFF);
            }
            assertEquals(16_384, activeChunk(out).length);
        }

        @Test
        void reservedStreamWithNoWritesReturnsEmptyArray() throws Exception {
            final OutputStream out = newSizeLimitedOutputStream(64);
            reserve(out, 16);
            assertEquals(16, activeChunk(out).length);
            assertArrayEquals(new byte[0], toByteArray(out));
        }

        @Test
        void shortWriteAfterUnalignedFirstChunkAllocatesStandardChunk() throws Exception {
            final OutputStream out = newSizeLimitedOutputStream(32_768);
            final byte[] first = new byte[10];
            final byte[] second = new byte[5];
            Arrays.fill(first, (byte) 1);
            Arrays.fill(second, (byte) 2);
            out.write(first);
            out.write(second);
            assertEquals(8_192, activeChunk(out).length);
            final byte[] combined = toByteArray(out);
            assertEquals(15, combined.length);
            assertArrayEquals(first, Arrays.copyOfRange(combined, 0, 10));
            assertArrayEquals(second, Arrays.copyOfRange(combined, 10, 15));
        }
    }

    @Nested
    class Decoding {

        @Test
        void decodeNullCachedData() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            assertNull(tx.decode(null));
        }

        @Test
        void decodeEmptyData() {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            // CachedData with zero-length byte array decodes to null.
            final CachedData cd = new CachedData(0, new byte[0], 100);
            assertNull(tx.decode(cd));
        }

        @Test
        void missingPayloadIsTreatedAsAnEmptyEntryWithoutDecoding() {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            final CachedData data = Mockito.mock(CachedData.class);
            Mockito.when(data.getData()).thenReturn(null);
            assertNull(new KryoTranscoder<>(parser).decode(data));
            Mockito.verifyNoInteractions(parser);
        }

        @ParameterizedTest
        @ValueSource(ints = { 1, 2, 256, 512, 2048, -1 })
        void decodeRejectsForeignFlagsEvenForEmptyPayloads(final int foreignFlag) {
            final KryoTranscoder<String> tx = new KryoTranscoder<>();
            final byte[] payload = tx.encode("hello").getData();

            for (final byte[] data : new byte[][] { payload, new byte[0] }) {
                final CachedData foreign = new CachedData(foreignFlag, data, CachedData.MAX_SIZE);
                final KryoException error = assertThrows(KryoException.class, () -> tx.decode(foreign), "flags=" + foreignFlag + ", len=" + data.length);
                assertTrue(error.getMessage().contains("unsupported flags"), error.getMessage());
            }
        }

        @Test
        void directDecodeChecksTheReadersLimitBeforeDeserialization() {
            final CachedData payload = new KryoTranscoder<String>().encode("value");
            final int size = payload.getData().length;
            assertEquals("value", new KryoTranscoder<String>(size).decode(payload));

            final KryoParser parser = Mockito.mock(KryoParser.class);
            final KryoTranscoder<String> reader = new KryoTranscoder<>(size - 1, parser);
            assertThrows(IllegalArgumentException.class, () -> reader.decode(payload));
            Mockito.verifyNoInteractions(parser);
        }

        /** With the default registrations these samples must fail without leaking an Error. */
        @Test
        void defaultRegistrationsRejectSampledCountersWithKryoException() {
            final KryoTranscoder<Object> tx = new KryoTranscoder<>();

            for (int i = 0; i < 10_000; i++) {
                final String counter = Integer.toString(i);
                final CachedData cd = new CachedData(0, counter.getBytes(StandardCharsets.US_ASCII), CachedData.MAX_SIZE);
                assertThrows(KryoException.class, () -> tx.decode(cd), counter);
            }

            final CachedData maxCounter = new CachedData(0, "18446744073709551615".getBytes(StandardCharsets.US_ASCII), CachedData.MAX_SIZE);
            assertThrows(KryoException.class, () -> tx.decode(maxCounter));
        }

        @Test
        void customRegistrationCanProduceAValidAsciiCounter() {
            final KryoParser parser = ParserFactory.createKryoParser();
            // Kryo reserves two class tags and zigzag-encodes 25 as 50 (ASCII '2').
            // A digit-only filter would reject a valid value written by this same parser.
            parser.register(int.class, '4' - 2);
            final KryoTranscoder<Integer> tx = new KryoTranscoder<>(parser);
            final CachedData data = tx.encode(25);

            assertEquals(0, data.getFlags());
            assertArrayEquals("42".getBytes(StandardCharsets.US_ASCII), data.getData());
            assertEquals(25, tx.decode(data));
        }

        @Test
        void decodeIncompatibleClassChangeErrorIsReportedAsKryoException() {
            final KryoParser parser = Mockito.mock(KryoParser.class);
            final IncompatibleClassChangeError linkage = new IncompatibleClassChangeError("Class X does not implement the requested interface java.util.Map");
            Mockito.when(parser.decode(ArgumentMatchers.any(byte[].class))).thenThrow(linkage);

            final KryoException e = assertThrows(KryoException.class, () -> new KryoTranscoder<>(parser).decode(new CachedData(0, new byte[] { 1 }, 16)));
            assertSame(linkage, e.getCause());
            // The bare error is also what an incompatibly changed application class raises, so the
            // message must not claim the entry is foreign; it names both causes.
            assertTrue(e.getMessage().contains("not written by a compatible KryoTranscoder"), e.getMessage());
            assertTrue(e.getMessage().contains("binary-incompatible"), e.getMessage());
        }

        /**
         * Only the bare IncompatibleClassChangeError (a type-confused graph from foreign bytes) and
         * InstantiationError (counter digits) mean "not a compatible payload". Its other subclasses are
         * binary incompatibilities of the application's own classes and must not be disguised as such.
         */
        @Test
        void decodeBinaryIncompatibilityErrorsPropagateUnchanged() {
            for (final IncompatibleClassChangeError linkage : new IncompatibleClassChangeError[] { new NoSuchMethodError("'void Value.migrate()'"),
                    new NoSuchFieldError("version"), new IllegalAccessError("Value.version"), new AbstractMethodError("Value.migrate()") }) {
                final KryoParser parser = Mockito.mock(KryoParser.class);
                Mockito.when(parser.decode(ArgumentMatchers.any(byte[].class))).thenThrow(linkage);

                assertSame(linkage,
                        assertThrows(IncompatibleClassChangeError.class, () -> new KryoTranscoder<>(parser).decode(new CachedData(0, new byte[] { 1 }, 16))),
                        linkage.getClass().getName());
            }
        }

        @Test
        void decodeWrapsNoClassDefFoundErrorInKryoException() {
            final KryoParser parser = ParserFactory.createKryoParser();
            final NoClassDefFoundError missing = new NoClassDefFoundError("missing/PayloadClass");
            parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                    output.writeByte(1);
                }

                @Override
                public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                    input.readByte();
                    throw missing;
                }
            }, 50_009);

            final KryoTranscoder<ChunkedPayload> tx = new KryoTranscoder<>(parser);
            final CachedData encoded = tx.encode(new ChunkedPayload());
            final KryoException thrown = assertThrows(KryoException.class, () -> tx.decode(encoded));
            assertSame(missing, thrown.getCause());
        }
    }

    // ParserFactory has no unregister operation. Run each registration scenario in its own loader.
    private static void runIsolated(final Class<? extends Runnable> scenario) throws ReflectiveOperationException {
        final Class<?> checks = Class.forName(scenario.getName(), true, new IsolatedCacheClassLoader(true));
        ((Runnable) checks.getConstructor().newInstance()).run();
    }

    private static OutputStream newSizeLimitedOutputStream(final int maxSize) throws ReflectiveOperationException {
        final Class<?> streamType = Class.forName(KryoTranscoder.class.getName() + "$SizeLimitedOutputStream");
        final Constructor<?> ctor = streamType.getDeclaredConstructor(int.class);
        ctor.setAccessible(true);
        return (OutputStream) ctor.newInstance(maxSize);
    }

    private static byte[] toByteArray(final OutputStream stream) throws ReflectiveOperationException {
        final Method method = stream.getClass().getDeclaredMethod("toByteArray");
        method.setAccessible(true);
        return (byte[]) method.invoke(stream);
    }

    private static byte[] activeChunk(final OutputStream stream) throws ReflectiveOperationException {
        final Field field = stream.getClass().getDeclaredField("activeChunk");
        field.setAccessible(true);
        return (byte[]) field.get(stream);
    }

    private static void reserve(final OutputStream stream, final long expectedSize) throws ReflectiveOperationException {
        final Method method = stream.getClass().getDeclaredMethod("reserve", long.class);
        method.setAccessible(true);
        method.invoke(stream, expectedSize);
    }

    private static KryoParser chunkedParser(final AtomicInteger chunksWritten) {
        final KryoParser parser = ParserFactory.createKryoParser();
        parser.register(ChunkedPayload.class, new Serializer<ChunkedPayload>() {
            @Override
            public void write(final Kryo kryo, final Output output, final ChunkedPayload object) {
                final byte[] chunk = new byte[4096];
                for (int i = 0; i < ChunkedPayload.CHUNKS; i++) {
                    output.writeBytes(chunk);
                    chunksWritten.incrementAndGet();
                }
            }

            @Override
            public ChunkedPayload read(final Kryo kryo, final Input input, final Class<? extends ChunkedPayload> type) {
                throw new UnsupportedOperationException();
            }
        }, 50_001);
        return parser;
    }

    public static final class PayloadHolder {
        public ChunkedPayload payload = new ChunkedPayload();
    }

    public static final class ChunkedPayload {
        private static final int CHUNKS = 128;
    }

    /** Serializable itself, but Java serialization fails on its non-serializable field. */
    public static final class JavaSerializedHolder implements Serializable {
        private static final long serialVersionUID = 1L;
        @SuppressWarnings("serial")
        public Object field = new Object();
    }

    public static final class ByteArrayRegistrationChecks implements Runnable {
        @Override
        public void run() {
            final AtomicInteger writes = new AtomicInteger();
            ParserFactory.registerKryo(byte[].class, new Serializer<byte[]>() {
                @Override
                public void write(final Kryo kryo, final Output output, final byte[] value) {
                    // Simulate an application serializer with a per-message sequence number.
                    output.writeInt(writes.incrementAndGet());
                    output.writeInt(value.length);
                    output.writeBytes(value);
                }

                @Override
                public byte[] read(final Kryo kryo, final Input input, final Class<? extends byte[]> type) {
                    input.readInt();
                    return input.readBytes(input.readInt());
                }
            });
            final KryoTranscoder<byte[]> transcoder = new KryoTranscoder<>();
            // The large-array reservation also applies only to the stock encoding.
            for (final byte[] value : new byte[][] { {}, {}, { 1, 2, 3 }, new byte[16_384] }) {
                assertArrayEquals(value, transcoder.decode(transcoder.encode(value)));
            }
            assertEquals(4, writes.get());
        }
    }

    public static final class LateByteArrayRegistrationChecks implements Runnable {
        @Override
        public void run() {
            final KryoTranscoder<byte[]> transcoder = new KryoTranscoder<>(64);
            final byte[] empty = {};
            assertArrayEquals(empty, transcoder.decode(transcoder.encode(empty)));
            final byte[] large = new byte[16_384];

            // An explicit ID changes the header width while retaining Kryo's stock serializer.
            ParserFactory.registerKryo(byte[].class, 40_000);
            final byte[] expected = ParserFactory.createKryoParser().encode(large);
            assertArrayEquals(expected, new KryoTranscoder<byte[]>(expected.length).encode(large).getData());
            assertThrows(IllegalArgumentException.class, () -> new KryoTranscoder<byte[]>(expected.length - 1).encode(large));

            // This application stores only zero-filled buffers. Even large arrays have a tiny representation.
            final AtomicInteger writes = new AtomicInteger();
            ParserFactory.registerKryo(byte[].class, new Serializer<byte[]>() {
                @Override
                public void write(final Kryo kryo, final Output output, final byte[] value) {
                    writes.incrementAndGet();
                    output.writeInt(value.length);
                }

                @Override
                public byte[] read(final Kryo kryo, final Input input, final Class<? extends byte[]> type) {
                    return new byte[input.readInt()];
                }
            });
            assertAll(() -> assertArrayEquals(empty, transcoder.decode(transcoder.encode(empty))),
                    () -> assertArrayEquals(large, transcoder.decode(transcoder.encode(large))), () -> assertEquals(2, writes.get()));
        }
    }
}
