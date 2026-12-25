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
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.KryoSerializable;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.serializers.DefaultSerializers;
import com.esotericsoftware.kryo.serializers.TimeSerializers;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;

class CacheKryoTest {
    /** 01:30 occurs twice on this day, an hour apart. Only the offset tells this later one from the earlier one. */
    private static final ZonedDateTime LATER_IN_NEW_YORK = ZonedDateTime.ofStrict(LocalDateTime.of(2020, 11, 1, 1, 30), ZoneOffset.ofHours(-5),
            ZoneId.of("America/New_York"));

    private final KryoParser cache = CacheKryo.createParser();

    @Nested
    class ParserRegistrations {

        @Test
        void globalClassRegistrationsPreserveUserCodecsAndExistingUuidPayloads() throws ReflectiveOperationException {
            runIsolated(RegistrationChecks.class);
        }

        @Test
        void displacedZonedDateTimeStillPreservesOffsetsAndReadsNameBasedPayloads() throws ReflectiveOperationException {
            runIsolated(DisplacedZoneChecks.class);
        }

        @Test
        @SuppressWarnings("unchecked")
        void displacedTypesUseDistinctFreeIdsAndProbesCannotBeReadAsValues() {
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
            }).when(parser).serialize(ArgumentMatchers.any(KryoSerializable.class), ArgumentMatchers.isNull(), ArgumentMatchers.any(OutputStream.class));

            try (var factory = Mockito.mockStatic(ParserFactory.class)) {
                factory.when(ParserFactory::createKryoParser).thenReturn(parser);
                assertSame(parser, CacheKryo.createParser());
            }
            Mockito.verify(parser).register(ArgumentMatchers.eq(Timestamp.class), ArgumentMatchers.any(Serializer.class), ArgumentMatchers.eq(16_381));
            Mockito.verify(parser).register(ArgumentMatchers.eq(UUID.class), ArgumentMatchers.any(Serializer.class), ArgumentMatchers.eq(16_382));
            Mockito.verify(parser).register(ArgumentMatchers.eq(ZonedDateTime.class), ArgumentMatchers.any(Serializer.class), ArgumentMatchers.eq(16_383));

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
        void defaultTranscoderHonorsGlobalByteArraySerializerEvenForEmptyArrays() throws ReflectiveOperationException {
            runIsolated(ByteArrayRegistrationChecks.class);
        }

        @Test
        void existingTranscoderRechecksTheByteArraySerializerAfterRegistrationChanges() throws ReflectiveOperationException {
            runIsolated(LateByteArrayRegistrationChecks.class);
        }
    }

    @Nested
    class OffHeapArrayLimits {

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
    }

    @Nested
    class DecodingFailures {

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
    }

    @Nested
    class TimestampEncoding {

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

        @ParameterizedTest
        @ValueSource(longs = { Long.MIN_VALUE, Long.MAX_VALUE })
        void timestampNanosCanCrossEitherBoundaryOfTheMillisecondRange(final long millis) {
            for (final int nanos : new int[] { 0, 1, 192_000_000, 807_000_000, 999_000_000, 999_999_999 }) {
                final Timestamp value = new Timestamp(millis);
                value.setNanos(nanos);
                final Timestamp result = cache.decode(cache.encode(value));
                assertEquals(value.getTime(), result.getTime());
                assertEquals(value.getNanos(), result.getNanos());
            }
        }

        @Test
        void truncatedPreciseTimestampDoesNotDecodeAsTheEpoch() {
            final byte[] encoded = cache.encode(Timestamp.from(Instant.ofEpochSecond(-1, 123_456_789)));
            final byte[] truncated = Arrays.copyOf(encoded, encoded.length - 1);
            assertThrows(KryoException.class, () -> cache.decode(truncated));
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

    @Nested
    class UuidEncoding {

        @Test
        void legacyUuidWrittenWithReflectiveAccessKeepsBothHalves() {
            // Produced by the unmodified abacus-common 8.3.6 parser with java.util open to Kryo.
            final byte[] legacy = HexFormat.of().parseHex("01006a6176612e7574696c2e555549c4f5f2f68fc28caa9af1c28caaf6909eabb424");
            assertEquals(UUID.fromString("12345678-8765-4321-8765-abcdef012345"), cache.<UUID> decode(legacy));
        }
    }

    @Nested
    class ZonedDateTimeEncoding {

        @Test
        void zonedDateTimesThatKryoRestoresKeepTheExistingWireFormat() {
            final KryoParser legacy = ParserFactory.createKryoParser();
            final LocalDateTime noon = LocalDateTime.of(2020, 7, 1, 12, 0);
            final ZonedDateTime[] values = { LATER_IN_NEW_YORK.withEarlierOffsetAtOverlap(), ZonedDateTime.of(noon, ZoneId.of("America/New_York")),
                    ZonedDateTime.of(noon, ZoneId.of("Z")), ZonedDateTime.of(noon, ZoneId.of("UTC+01:00")), null,
                    ZonedDateTime.of(LocalDateTime.MIN, ZoneOffset.MAX), ZonedDateTime.of(LocalDateTime.MAX, ZoneOffset.MIN) };
            final byte[] legacyBytes = legacy.encode(values);

            assertArrayEquals(legacyBytes, cache.encode(values));
            assertArrayEquals(values, cache.<ZonedDateTime[]> decode(legacyBytes));
            assertArrayEquals(values, legacy.<ZonedDateTime[]> decode(cache.encode(values)));
        }

        @Test
        void laterOffsetOfARepeatedLocalTimeSurvives() {
            final ZonedDateTime earlier = LATER_IN_NEW_YORK.withEarlierOffsetAtOverlap();
            assertEquals(LATER_IN_NEW_YORK.toInstant(), earlier.toInstant().plusSeconds(3600));
            // Lord Howe Island has a 30-minute overlap. Algiers moved back from +00:12:12 to +00:09:21.
            final ZonedDateTime halfHour = ZonedDateTime.of(LocalDateTime.of(2020, 4, 5, 1, 45, 6, 123_456_789), ZoneId.of("Australia/Lord_Howe"))
                    .withLaterOffsetAtOverlap();
            assertEquals(halfHour.toInstant(), halfHour.withEarlierOffsetAtOverlap().toInstant().plusSeconds(1800));
            final ZonedDateTime offsetWithSeconds = ZonedDateTime.ofStrict(LocalDateTime.of(1891, 3, 15, 23, 58), ZoneOffset.ofHoursMinutesSeconds(0, 9, 21),
                    ZoneId.of("Africa/Algiers"));
            assertEquals(ZoneOffset.ofHoursMinutesSeconds(0, 12, 12), offsetWithSeconds.withEarlierOffsetAtOverlap().getOffset());
            final ZonedDateTime[] values = { LATER_IN_NEW_YORK, earlier, null, halfHour, offsetWithSeconds, LATER_IN_NEW_YORK };
            final Object[] payload = { values, LATER_IN_NEW_YORK, "end" };

            assertArrayEquals(payload, CacheKryo.createParser().<Object[]> decode(cache.encode(payload)));
            assertEquals(LATER_IN_NEW_YORK, cache.deepCopy(LATER_IN_NEW_YORK));

            // The off-heap codec supplies the type and omits the class header.
            final ByteArrayOutputStream typed = new ByteArrayOutputStream();
            cache.serialize(values, typed);
            assertArrayEquals(values, cache.deserialize(new ByteArrayInputStream(typed.toByteArray()), ZonedDateTime[].class));
        }

        @Test
        void olderReadersRejectTheLaterOffsetInsteadOfShiftingIt() {
            final byte[] encoded = cache.encode(LATER_IN_NEW_YORK);
            assertThrows(RuntimeException.class, () -> ParserFactory.createKryoParser().decode(encoded));
        }

        @ParameterizedTest
        @ValueSource(strings = { "America/New_York", "Missing/Zone" })
        void legacyZonedDateTimeRejectsUnresolvableLocalTimes(final String zone) {
            // New York skipped 02:00 through 02:59 on this date. Construct the old wire
            // format directly because ZonedDateTime.of would already move 02:30 to 03:30.
            try (Output out = new Output(64)) {
                new TimeSerializers.LocalDateTimeSerializer().write(new Kryo(), out, LocalDateTime.of(2020, 3, 8, 2, 30));
                out.writeString(zone);

                final KryoException failure = assertThrows(KryoException.class,
                        () -> cache.deserialize(new ByteArrayInputStream(out.toBytes()), ZonedDateTime.class));
                assertTrue(failure.getCause() instanceof DateTimeException);
            }
        }

        @Test
        void explicitOffsetMustBeValidForTheStoredLocalTimeAndZone() {
            // Build the typed off-heap format with a valid offset that New York cannot use at this time.
            try (Output out = new Output(64)) {
                final Kryo kryo = new Kryo();
                new TimeSerializers.LocalDateTimeSerializer().write(kryo, out, LATER_IN_NEW_YORK.toLocalDateTime());
                out.writeString(null);
                new TimeSerializers.ZoneOffsetSerializer().write(kryo, out, ZoneOffset.ofHours(-6));
                final int zoneStart = out.position();
                out.writeString(LATER_IN_NEW_YORK.getZone().getId());
                final KryoException failure = assertThrows(KryoException.class,
                        () -> cache.deserialize(new ByteArrayInputStream(out.toBytes()), ZonedDateTime.class));
                assertTrue(failure.getCause() instanceof DateTimeException);

                out.setPosition(zoneStart);
                out.writeString(null);
                assertThrows(KryoException.class, () -> cache.deserialize(new ByteArrayInputStream(out.toBytes()), ZonedDateTime.class));
            }
        }
    }

    // ParserFactory has no unregister operation. Run each registration scenario in its own loader.
    private static void runIsolated(final Class<? extends Runnable> scenario) throws ReflectiveOperationException {
        final Class<?> checks = Class.forName(scenario.getName(), true, new IsolatedCacheClassLoader(true));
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
            ParserFactory.registerKryo(ZonedDateTime.class, new Serializer<ZonedDateTime>() {
                @Override
                public void write(final Kryo kryo, final Output output, final ZonedDateTime value) {
                    output.writeString(value.toString());
                }

                @Override
                public ZonedDateTime read(final Kryo kryo, final Input input, final Class<? extends ZonedDateTime> type) {
                    return ZonedDateTime.parse(input.readString());
                }
            });
            final KryoParser application = ParserFactory.createKryoParser();
            final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-2, 999_999_999));
            final KryoParser reader = CacheKryo.sharedParser();
            for (final Object value : new Object[] { id, precise, LATER_IN_NEW_YORK }) {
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

    public static final class DisplacedZoneChecks implements Runnable {
        @Override
        public void run() {
            final ZonedDateTime earlier = LATER_IN_NEW_YORK.withEarlierOffsetAtOverlap();
            // Kryo adds two to a numeric ID in its class header. Discover the actual built-in ID.
            final int id = new Input(ParserFactory.createKryoParser().encode(earlier)).readVarInt(true) - 2;
            ParserFactory.registerKryo(AdditionalValue.class, id);
            final KryoParser legacy = ParserFactory.createKryoParser();
            final byte[] oldValue = legacy.encode(earlier);
            assertEquals(1, oldValue[0], "the displaced type was previously written by name");

            final KryoParser writer = CacheKryo.createParser();
            final KryoParser reader = CacheKryo.createParser();
            assertEquals(earlier, reader.decode(oldValue));
            assertEquals(LATER_IN_NEW_YORK, reader.decode(writer.encode(LATER_IN_NEW_YORK)));
            final AdditionalValue applicationValue = new AdditionalValue();
            applicationValue.value = 42;
            assertEquals(42, reader.<AdditionalValue> decode(legacy.encode(applicationValue)).value);
            assertArrayEquals(legacy.encode(applicationValue), writer.encode(applicationValue));
        }
    }
}
