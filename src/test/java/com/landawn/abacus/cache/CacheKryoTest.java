/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.KryoSerializable;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.serializers.DefaultSerializers;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;

class CacheKryoTest {
    private final KryoParser cache = CacheKryo.createParser();

    @Test
    void offHeapArrayLimitIncludesTheLengthButOmitsTheClassHeader() {
        // Kryo writes length + 1. At length 127 its varint grows from one byte to two.
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(cache, short[].class, 126, 253));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, short[].class, 127, 255));
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(cache, short[].class, 127, 256));
    }

    @Test
    void largeNativeRegionsStillRespectTheSerializationBufferLimit() {
        // Exercise multi-gigabyte lengths without allocating either the arrays or native memory.
        final long twoGiB = 1L << 31;
        final long fourGiB = 2 * twoGiB;
        final int maxBuffer = Integer.MAX_VALUE - 8;
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(cache, boolean[].class, maxBuffer - 5, twoGiB));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, boolean[].class, maxBuffer - 4, twoGiB));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, char[].class, 1 << 30, twoGiB));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, short[].class, 1 << 30, fourGiB));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, float[].class, 1 << 29, fourGiB));
        assertTrue(CacheKryo.exceedsOffHeapArrayLimit(cache, double[].class, 3 << 27, fourGiB));
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(cache, int[].class, 1 << 30, twoGiB));
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(cache, long[].class, 1 << 30, twoGiB));
        assertEquals(0, CacheKryo.fixedArrayPayloadSize(cache, new double[1], fourGiB));
    }

    @Test
    void defaultTranscoderHonorsGlobalByteArraySerializerEvenForEmptyArrays() throws ReflectiveOperationException {
        final Class<?> checks = Class.forName(ByteArrayRegistrationChecks.class.getName(), true, new IsolatedCacheClassLoader(true));
        ((Runnable) checks.getConstructor().newInstance()).run();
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

    @Test
    void existingTranscoderRechecksTheByteArraySerializerAfterRegistrationChanges() throws ReflectiveOperationException {
        final Class<?> checks = Class.forName(LateByteArrayRegistrationChecks.class.getName(), true, new IsolatedCacheClassLoader(true));
        ((Runnable) checks.getConstructor().newInstance()).run();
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

    @Test
    void globalClassRegistrationsPreserveUserCodecsAndExistingUuidPayloads() throws ReflectiveOperationException {
        // ParserFactory has no unregister operation. The test must not change any other reader.
        final Class<?> checks = Class.forName(RegistrationChecks.class.getName(), true, new IsolatedCacheClassLoader(true));
        ((Runnable) checks.getConstructor().newInstance()).run();
    }

    public static final class RegistrationChecks implements Runnable {
        @Override
        public void run() {
            final UUID id = new UUID(1, 2);
            final KryoParser original = CacheKryo.createParser();
            final byte[] cachedId = original.encode(id);
            // The next implicit ID in abacus-common used to collide with the cache's UUID ID.
            ParserFactory.registerKryo(AdditionalValue.class);
            final KryoParser later = CacheKryo.createParser();
            assertAll(() -> assertEquals(id, original.decode(cachedId)), () -> assertEquals(id, later.decode(cachedId)),
                    () -> assertArrayEquals(cachedId, later.encode(id)), () -> checkCustomRegistrations(id));
        }

        private static void checkCustomRegistrations(final UUID id) {
            // An application may already own the preferred cache ID. It must keep both
            // its registration and the ability to use UUIDs with an independent reader.
            ParserFactory.registerKryo(AdditionalValue.class, 16_381);
            final KryoParser withCollision = CacheKryo.createParser();
            final AdditionalValue valueAtPreferredId = new AdditionalValue();
            valueAtPreferredId.value = 42;
            final AdditionalValue read = withCollision.decode(ParserFactory.createKryoParser().encode(valueAtPreferredId));
            assertEquals(42, read.value);
            assertEquals(id, CacheKryo.createParser().decode(withCollision.encode(id)));

            ParserFactory.registerKryo(UUID.class, new DefaultSerializers.UUIDSerializer(), 13_000);
            ParserFactory.registerKryo(Timestamp.class, new Serializer<Timestamp>() {
                @Override
                public void write(final Kryo kryo, final Output output, final Timestamp value) {
                    output.writeLong(value.getTime());
                    output.writeInt(value.getNanos());
                }

                @Override
                public Timestamp read(final Kryo kryo, final Input input, final Class<? extends Timestamp> type) {
                    final Timestamp result = new Timestamp(input.readLong());
                    result.setNanos(input.readInt());
                    return result;
                }
            });
            final KryoParser application = ParserFactory.createKryoParser();
            final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-2, 999_999_999));
            final KryoParser reader = CacheKryo.sharedParser();
            for (final Object value : new Object[] { id, precise }) {
                final byte[] legacy = application.encode(value);
                assertEquals(value, reader.decode(legacy));
                assertArrayEquals(legacy, reader.encode(value));
                assertEquals(value, application.decode(reader.encode(value)));
            }
        }
    }

    public static final class AdditionalValue {
        public int value;
    }

    @Test
    void millisecondTimestampsKeepTheExistingWireFormatAndDoNotConsumeTheNextField() {
        final KryoParser legacy = ParserFactory.createKryoParser();
        final Timestamp[] values = { new Timestamp(0), new Timestamp(128), new Timestamp(-1), null, new Timestamp(Long.MIN_VALUE),
                new Timestamp(Long.MAX_VALUE), new Timestamp(0) };
        final byte[] legacyBytes = legacy.encode(values);

        assertArrayEquals(legacyBytes, cache.encode(values));
        assertArrayEquals(values, cache.<Timestamp[]> decode(legacyBytes));
        assertArrayEquals(values, legacy.<Timestamp[]> decode(cache.encode(values)));
    }

    @Test
    void mixedPrecisionAndPreEpochTimestampsRoundTripAcrossIndependentParsers() {
        final Timestamp beforeEpoch = Timestamp.from(Instant.ofEpochSecond(-1, 999_999_999));
        final Timestamp afterEpoch = Timestamp.from(Instant.ofEpochSecond(1, 1));
        final Timestamp[] values = { beforeEpoch, new Timestamp(0), afterEpoch, new Timestamp(128), null, beforeEpoch };
        final UUID id = UUID.fromString("ba5a53b0-1d6f-4767-98f4-fce35f6b7877");
        final Object[] payload = { values, id, new UUID[] { id, null }, "end" };

        assertArrayEquals(payload, CacheKryo.createParser().<Object[]> decode(cache.encode(payload)));
    }

    @Test
    void legacyUuidWrittenWithReflectiveAccessKeepsBothHalves() {
        // Produced by the unmodified abacus-common 8.3.6 parser with java.util open to Kryo.
        final byte[] legacy = HexFormat.of().parseHex("01006a6176612e7574696c2e555549c4f5f2f68fc28caa9af1c28caaf6909eabb424");
        assertEquals(UUID.fromString("12345678-8765-4321-8765-abcdef012345"), cache.<UUID> decode(legacy));
    }

    @ParameterizedTest
    @ValueSource(ints = { -1, 1_000_000_000 })
    void malformedTimestampFractionIsRejected(final int nanos) {
        final byte[] original = cache.encode(Timestamp.from(Instant.ofEpochSecond(0, 1)));
        // Replace the final one-byte fraction, retaining the parser's type ID and marker.
        try (Output output = new Output(original.length + 5)) {
            output.write(original, 0, original.length - 1);
            output.writeVarInt(nanos, true);
            final byte[] damaged = output.toBytes();
            final KryoException failure = assertThrows(KryoException.class, () -> cache.decode(damaged));
            assertTrue(failure.getMessage().contains("nanoseconds"), failure::getMessage);
        }
    }

    @Test
    void preciseTimestampRejectsAnInvalidSecondAnchor() {
        final byte[] encoded = cache.encode(Timestamp.from(Instant.ofEpochSecond(0, 1)));
        // A one-byte nanos field follows the two-byte varint for 500 ms.
        encoded[encoded.length - 3] ^= 1;
        final KryoException failure = assertThrows(KryoException.class, () -> cache.decode(encoded));
        assertTrue(failure.getMessage().contains("midpoint"), failure::getMessage);
    }

    @Test
    void preciseTimestampMarkerSurvivesStreamRefillsBetweenBytes() {
        final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-1, 123_456_789));
        final Timestamp[] values = { new Timestamp(0), precise, new Timestamp(0), precise };
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        cache.serialize(values, out);
        final ByteArrayInputStream oneBytePerRead = new ByteArrayInputStream(out.toByteArray()) {
            @Override
            public int read(final byte[] bytes, final int offset, final int length) {
                return super.read(bytes, offset, Math.min(length, 1));
            }
        };

        assertArrayEquals(values, cache.deserialize(oneBytePerRead, Timestamp[].class));
    }

    @Test
    void timestampNanosCanCrossEitherBoundaryOfTheMillisecondRange() {
        for (final long millis : new long[] { Long.MIN_VALUE, Long.MAX_VALUE }) {
            for (final int nanos : new int[] { 0, 1, 192_000_000, 807_000_000, 999_000_000, 999_999_999 }) {
                final Timestamp value = new Timestamp(millis);
                value.setNanos(nanos);
                final Timestamp result = cache.decode(cache.encode(value));
                assertEquals(value.getTime(), result.getTime());
                assertEquals(value.getNanos(), result.getNanos());
            }
        }
    }

    @Test
    void truncatedPreciseTimestampDoesNotDecodeAsTheEpoch() {
        final byte[] encoded = cache.encode(Timestamp.from(Instant.ofEpochSecond(-1, 123_456_789)));
        final byte[] truncated = Arrays.copyOf(encoded, encoded.length - 1);
        assertThrows(KryoException.class, () -> cache.decode(truncated));
    }

    @Test
    @SuppressWarnings("unchecked")
    void displacedTimestampAndUuidUseDistinctFreeIdsAndProbesCannotBeReadAsValues() {
        // Use a fresh resolver without abacus-common's Timestamp registration. The
        // first fallback ID already belongs to an application class.
        final Kryo kryo = new Kryo();
        kryo.register(AdditionalValue.class, 16_380);
        final KryoParser parser = Mockito.mock(KryoParser.class);
        Mockito.doAnswer(call -> {
            final KryoSerializable probe = call.getArgument(0);
            probe.write(kryo, new Output(16));
            assertThrows(KryoException.class, () -> probe.read(kryo, new Input(new byte[0])));
            return null;
        }).when(parser).serialize(Mockito.any(KryoSerializable.class), Mockito.isNull(), Mockito.any(OutputStream.class));

        try (var factory = Mockito.mockStatic(ParserFactory.class)) {
            factory.when(ParserFactory::createKryoParser).thenReturn(parser);
            assertSame(parser, CacheKryo.createParser());
        }
        Mockito.verify(parser).register(Mockito.eq(Timestamp.class), Mockito.any(Serializer.class), Mockito.eq(16_381));
        Mockito.verify(parser).register(Mockito.eq(UUID.class), Mockito.any(Serializer.class), Mockito.eq(16_382));

        // Neither an absent nor an implicit registration gives a fixed byte-array header.
        assertEquals(0, CacheKryo.fixedArrayPayloadSize(parser, new byte[128], 128));
        kryo.setRegistrationRequired(false);
        kryo.getRegistration(byte[].class);
        assertEquals(0, CacheKryo.fixedArrayPayloadSize(parser, new byte[128], 128));

        // An application serializer may compress the entire array into a few bytes.
        kryo.register(double[].class, Mockito.mock(Serializer.class), 16_383);
        assertFalse(CacheKryo.exceedsOffHeapArrayLimit(parser, double[].class, 1 << 29, 1L << 31));
    }

    @Test
    void decodePreservesRegistrationConflictsAndTheOriginalPayloadFailure() {
        final byte[] payload = { 42 };
        final KryoParser parser = Mockito.mock(KryoParser.class);
        final IllegalArgumentException failure = new IllegalArgumentException("decode failed");
        Mockito.when(parser.decode(payload)).thenThrow(failure);
        Mockito.when(parser.decode(new byte[] { 0 })).thenThrow(new IllegalArgumentException("duplicate ID")).thenThrow(new KryoException("probe failed"));

        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> CacheKryo.decode(parser, payload, "test")));
        assertSame(failure, assertThrows(KryoException.class, () -> CacheKryo.decode(parser, payload, "test")).getCause());
    }

    @Test
    void instantiationErrorFromAnAbstractPayloadKeepsItsCause() {
        final KryoParser parser = Mockito.mock(KryoParser.class);
        final InstantiationError failure = new InstantiationError("abstract value");
        final byte[] payload = { 1 };
        Mockito.when(parser.decode(payload)).thenThrow(failure);
        assertSame(failure, assertThrows(KryoException.class, () -> CacheKryo.decode(parser, payload, "test")).getCause());
    }

    @Test
    void corruptPayloadsThrowingIllegalArgumentExceptionAreWrappedInKryoException() {
        // BigIntegerSerializer throws NumberFormatException (extends IllegalArgumentException) on zero-length magnitude.
        final byte[] bigIntBytes = cache.encode(java.math.BigInteger.ZERO);
        final byte[] badBigInt = new byte[] { bigIntBytes[0], 1 };
        final KryoException bigIntFailure = assertThrows(KryoException.class, () -> CacheKryo.decode(cache, badBigInt, "test"));
        assertTrue(bigIntFailure.getCause() instanceof IllegalArgumentException);

        // CollectionSerializer throws IllegalArgumentException on negative collection capacity.
        // Preserve the full Kryo class tag prefix before replacing the trailing 1-byte length (1 = empty).
        final byte[] listBytes = cache.encode(new java.util.ArrayList<>());
        final byte[] badList;
        try (Output out = new Output(listBytes.length + 8)) {
            out.write(listBytes, 0, listBytes.length - 1);
            out.writeVarIntFlag(false, Integer.MIN_VALUE + 1, true);
            badList = out.toBytes();
        }
        final KryoException listFailure = assertThrows(KryoException.class, () -> CacheKryo.decode(cache, badList, "test"));
        assertTrue(listFailure.getCause() instanceof IllegalArgumentException);

        assertThrows(IllegalArgumentException.class, () -> CacheKryo.decode(cache, null, "test"));
    }

    @Test
    void timestampSerializerSupportsCopyIncludingRangeBoundaries() {
        for (final Timestamp ts : new Timestamp[] { Timestamp.from(Instant.ofEpochSecond(0, 123_456_789)),
                Timestamp.from(Instant.ofEpochSecond(-1, 987_654_321)), new Timestamp(Long.MIN_VALUE), new Timestamp(Long.MAX_VALUE) }) {
            final Timestamp copy = cache.deepCopy(ts);
            assertEquals(ts.getTime(), copy.getTime());
            assertEquals(ts.getNanos(), copy.getNanos());
            org.junit.jupiter.api.Assertions.assertNotSame(ts, copy);
        }
    }
}
