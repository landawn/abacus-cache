/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.IsolatedOffHeapClasses.assertRawValuesRoundTrip;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.AbstractQueue;
import java.util.AbstractSequentialList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TransferQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.parser.Parser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ByteArrayOutputStream;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableChar;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;

/** JSON fallback encodings and reconstruction when Kryo is unavailable. */
class OffHeapCacheJsonFallbackTest {

    // Text and wrappers

    @Test
    void jsonFallbackPreservesTextCodeUnitsAndRawBytes() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                // An isolated high surrogate, an isolated low surrogate, then a valid supplementary code point.
                final String mixed = "\uD800x\uDC00\uD83D\uDCBC";
                for (final Object value : List.of(mixed, "", "\\uD800", '\uD800', '\uDC00', MutableChar.of('\uD800'), u.OptionalChar.of('\uDC00'),
                        u.OptionalChar.empty(), Optional.of(mixed), Optional.of(""), Optional.empty(), Optional.of(true), Optional.of(123),
                        u.Optional.of(mixed), u.Optional.of(""), u.Optional.empty(), u.Nullable.of(mixed), u.Nullable.of(""), u.Nullable.of(null),
                        u.Nullable.empty(), Holder.of(mixed), Holder.of(""), Holder.of(null))) {
                    assertTrue(cache.put("key", value));
                    assertEquals(value, cache.getOrNull("key"), value.getClass().getName());
                }
                for (final CharSequence value : List.of(new StringBuilder(mixed), new StringBuffer(mixed))) {
                    assertTrue(cache.put("key", value));
                    final Object restored = cache.getOrNull("key");
                    assertEquals(value.getClass(), restored.getClass());
                    assertEquals(mixed, restored.toString());
                }

                final String[] strings = { mixed, "", null };
                final Character[] characters = { '\uD800', null, '\uDC00', '\uD83D', '\uDCBC' };
                assertTrue(cache.put("key", strings));
                assertArrayEquals(strings, (String[]) cache.getOrNull("key"));
                assertTrue(cache.put("key", characters));
                assertArrayEquals(characters, (Character[]) cache.getOrNull("key"));
                assertTrue(cache.put("key", mixed.toCharArray()));
                assertArrayEquals(mixed.toCharArray(), (char[]) cache.getOrNull("key"));
                final byte[] bytes = { 0, (byte) 0xff, (byte) 0xed, (byte) 0xa0, (byte) 0x80 };
                assertTrue(cache.put("key", bytes));
                assertArrayEquals(bytes, (byte[]) cache.getOrNull("key"));
            } finally {
                cache.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "[", "[\"a\"", "[]", "[\"a\", \"b\"]", "unwrapped", "null" })
    void jsonTextFallbackRejectsMissingOrExtraElements(final String json) {
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(ParserFactory.createJsonParser(),
                json.getBytes(StandardCharsets.UTF_8), N.typeOf(String.class)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void jsonFallbackKeepsPlainFormatForUnambiguousWrapperArrays() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final BiConsumer<Object, ByteArrayOutputStream> writer = (BiConsumer<Object, ByteArrayOutputStream>) classes.field("SERIALIZER").get(null);
            final var parser = ParserFactory.createJsonParser();
            for (final Object[] source : List.of(new Optional<?>[] { Optional.empty(), Optional.of("null") },
                    new Optional<?>[][] { null, { Optional.of("value") } }, new OptionalInt[][] { null, { OptionalInt.empty() } },
                    new u.Nullable<?>[][] { { u.Nullable.empty(), u.Nullable.of("") }, null, {} }, new Holder<?>[][] { null, { Holder.of(1) } })) {
                final ByteArrayOutputStream output = new ByteArrayOutputStream();
                final ByteArrayOutputStream expected = new ByteArrayOutputStream();
                parser.serialize(source, expected);
                writer.accept(source, output);
                assertArrayEquals(expected.toByteArray(), output.toByteArray());
                assertArrayEquals(source, (Object[]) AbstractOffHeapCache.deserializeJsonFallback(parser, output.toByteArray(), N.typeOf(source.getClass())));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void jsonFallbackDistinguishesNullArrayElementsFromEmptyAndPresentNullWrappers(final OffHeapBackend backend) throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache(backend);
            try {
                for (final Object[] source : List.of(new Optional<?>[] { Optional.empty(), null, Optional.of("") },
                        new OptionalInt[] { null, OptionalInt.empty(), OptionalInt.of(0) },
                        new OptionalDouble[] { null, OptionalDouble.of(-0.0), OptionalDouble.of(Double.MAX_VALUE) },
                        new u.Optional<?>[] { null, u.Optional.empty(), u.Optional.of(List.of(1, 2)) },
                        new u.OptionalBoolean[] { null, u.OptionalBoolean.of(false), u.OptionalBoolean.empty() },
                        new u.OptionalChar[] { u.OptionalChar.of('\uD800'), u.OptionalChar.empty(), null },
                        new u.Nullable<?>[][] { { u.Nullable.of(null), null, u.Nullable.empty(), u.Nullable.of("null") }, null, {} },
                        new Holder<?>[] { Holder.of(null), null, Holder.of(false), Holder.of(""), Holder.of(Map.of("one", 1)) })) {
                    assertTrue(cache.put("wrappers", source));
                    final Object restored = cache.getOrNull("wrappers");
                    assertEquals(source.getClass(), restored.getClass());
                    assertArrayEquals(source, (Object[]) restored, source.getClass().getTypeName());
                    cache.clear();
                }
            } finally {
                cache.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "{}", "{\"values\":null}", "{\"otherX\":[]}", "{\"values\":[[]]}", "{\"values\":[[1, 2]]}", "{\"values\":[[1]]",
            "{\"values\":[1]}", "{\"values\":[,]}", "{\"values\":[[1],]}", "{\"values\":[null]}", "{\"values\":[[,]]}" })
    void jsonFallbackRejectsMalformedWrapperArrays(final String json) {
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(ParserFactory.createJsonParser(),
                json.getBytes(StandardCharsets.UTF_8), N.typeOf(Holder[].class)));
    }

    @Test
    void jsonFallbackRejectsMissingParserResultsForWrappersAndEnumValues() {
        final Parser<?, ?> parser = Mockito.mock(Parser.class);
        final byte[] bytes = "[]".getBytes(StandardCharsets.UTF_8);
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(parser, bytes, N.typeOf(u.Nullable.class)));
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(parser, bytes, N.typeOf(TimeUnit.class)));
        final byte[] wrapped = "{\"values\":[false]}".getBytes(StandardCharsets.UTF_8);
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(parser, wrapped, N.typeOf(u.Nullable[].class)));
    }

    @Test
    void jsonFallbackDelegatesEmptyAndNonWrapperArraysToPlainParserAndRoundTripsPrimitiveMatrix() throws Exception {
        final Parser<?, ?> parser = Mockito.mock(Parser.class);
        final String[] emptyStrings = new String[0];
        final int[][] matrix = { { 1, 2 }, null };
        Mockito.doReturn(emptyStrings).when(parser).deserialize(Mockito.any(InputStream.class), Mockito.eq(String[].class));
        Mockito.doReturn(matrix).when(parser).deserialize(Mockito.any(InputStream.class), Mockito.eq(int[][].class));

        assertSame(emptyStrings, AbstractOffHeapCache.deserializeJsonFallback(parser, new byte[0], N.typeOf(String[].class)));
        assertSame(matrix, AbstractOffHeapCache.deserializeJsonFallback(parser, "{}".getBytes(StandardCharsets.UTF_8), N.typeOf(int[][].class)));

        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertTrue(cache.put("matrix", matrix));
                assertArrayEquals(matrix, (int[][]) cache.getOrNull("matrix"));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    void jsonFallbackKeepsReadingLegacyWrapperArraysAndNestedTimestampMilliseconds() {
        final var parser = ParserFactory.createJsonParser();
        final byte[] wrappers = "[null, \"\", \"value\"]".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(new Optional<?>[] { Optional.empty(), Optional.of(""), Optional.of("value") },
                (Object[]) AbstractOffHeapCache.deserializeJsonFallback(parser, wrappers, N.typeOf(Optional[].class)));
        final byte[] times = "[[-1, null, 0], null, []]".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(new Timestamp[][] { { new Timestamp(-1), null, new Timestamp(0) }, null, {} },
                (Object[]) AbstractOffHeapCache.deserializeJsonFallback(parser, times, N.typeOf(Timestamp[][].class)));
    }

    // Dates and timestamps

    @Test
    void jsonFallbackPreservesTopLevelDateAndTimestampPrecision() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                for (final Date value : List.of(new Date(123L), new Date(Long.MIN_VALUE), new Date(Long.MAX_VALUE),
                        Timestamp.from(Instant.ofEpochSecond(-90, 123_456_789)), new Timestamp(Long.MIN_VALUE), new Timestamp(Long.MAX_VALUE),
                        new java.sql.Date(1_234_567_890_123L), new java.sql.Date(Long.MAX_VALUE), new java.sql.Time(Long.MIN_VALUE))) {
                    assertTrue(cache.put("date", value));
                    final Object restored = cache.getOrNull("date");
                    assertEquals(value.getClass(), restored.getClass());
                    assertEquals(value, restored);
                }
                final Timestamp earliest = new Timestamp(Long.MIN_VALUE);
                earliest.setNanos(0);
                final Timestamp latest = new Timestamp(Long.MAX_VALUE);
                latest.setNanos(999_999_999);
                final Timestamp[] values = { earliest, null, latest };
                cache.clear(); // This one-segment test cache needs another slot size for the array.
                assertTrue(cache.put("dates", values));
                assertArrayEquals(values, (Timestamp[]) cache.getOrNull("dates"));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    void jsonFallbackUsesTheRecordedBaseTypeForDateSubclasses() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                // The type factory records the base types. Writing the subclass as ISO text
                // would leave a numeric reader unable to reconstruct the value after a successful put.
                final Date date = new Date(12345L) {
                };
                final Timestamp timestamp = new Timestamp(-12345L) {
                };
                timestamp.setNanos(123_456_789);
                for (final Date value : List.of(date, timestamp)) {
                    assertTrue(cache.put("date", value));
                    final Object restored = cache.getOrNull("date");
                    assertEquals(value.getClass().getSuperclass(), restored.getClass());
                    assertEquals(value, restored);
                }
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void jsonNestedTimestampWriterKeepsLegacyMillisecondPayloads() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final BiConsumer<Object, ByteArrayOutputStream> writer = (BiConsumer<Object, ByteArrayOutputStream>) classes.field("SERIALIZER").get(null);
            final var parser = ParserFactory.createJsonParser();
            final Timestamp[][] times = { { new Timestamp(-7), null, new Timestamp(0), new Timestamp(1) }, null, {},
                    { new Timestamp(Long.MIN_VALUE), new Timestamp(Long.MAX_VALUE) } };
            for (final Object[] source : List.of(times, new Timestamp[][][] { null, times, {} })) {
                final ByteArrayOutputStream legacy = new ByteArrayOutputStream();
                final ByteArrayOutputStream output = new ByteArrayOutputStream();
                parser.serialize(source, legacy);
                writer.accept(source, output);
                final byte[] bytes = output.toByteArray();
                assertArrayEquals(legacy.toByteArray(), bytes);
                assertArrayEquals(source, parser.deserialize(new ByteArrayInputStream(bytes), source.getClass()));
                assertArrayEquals(source, (Object[]) AbstractOffHeapCache.deserializeJsonFallback(parser, bytes, N.typeOf(source.getClass())));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void jsonFallbackPreservesNestedTimestampNanosAndNulls(final OffHeapBackend backend) throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache(backend);
            try {
                final Timestamp earliest = new Timestamp(Long.MIN_VALUE);
                earliest.setNanos(1);
                final Timestamp latest = new Timestamp(Long.MAX_VALUE);
                latest.setNanos(999_999_999);
                // A whole-millisecond fraction can still push getTime() across a long boundary.
                final Timestamp belowMin = new Timestamp(Long.MIN_VALUE);
                belowMin.setNanos(0);
                final Timestamp aboveMax = new Timestamp(Long.MAX_VALUE);
                aboveMax.setNanos(999_000_000);
                final Timestamp[][][] times = { { { earliest, null, latest }, {}, null }, null,
                        { { Timestamp.from(Instant.ofEpochSecond(-1, 123)), new Timestamp(-7), belowMin, aboveMax } } };
                assertTrue(cache.put("times", times));
                assertArrayEquals(times, (Timestamp[][][]) cache.getOrNull("times"));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void jsonTimestampWriterKeepsTheNumericFormatAcrossArrayBoundaries() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final BiConsumer<Object, ByteArrayOutputStream> writer = (BiConsumer<Object, ByteArrayOutputStream>) classes.field("SERIALIZER").get(null);
            final var parser = ParserFactory.createJsonParser();
            final ByteArrayOutputStream output = new ByteArrayOutputStream();
            final ByteArrayOutputStream expected = new ByteArrayOutputStream();
            final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-1, 999_999_999));
            writer.accept(precise, output);
            assertEquals("[-500, 999999999]", output.toString(StandardCharsets.US_ASCII));

            final Timestamp[] examples = { precise, null, new Timestamp(Long.MIN_VALUE), new Timestamp(Long.MAX_VALUE), new Timestamp(0) };
            final long[][] pairs = { { -500, 999_999_999 }, null, { -9_223_372_036_854_775_500L, 192_000_000 }, { 9_223_372_036_854_775_500L, 807_000_000 },
                    { 500, 0 } };
            for (final int length : new int[] { 0, 1, 2048 }) {
                final Timestamp[] values = new Timestamp[length];
                final long[][] parts = new long[length][];
                Arrays.setAll(values, i -> examples[i % examples.length]);
                Arrays.setAll(parts, i -> pairs[i % pairs.length]);
                output.reset();
                expected.reset();
                parser.serialize(parts, expected);
                writer.accept(values, output);
                assertArrayEquals(expected.toByteArray(), output.toByteArray());
                assertArrayEquals(values,
                        (Timestamp[]) AbstractOffHeapCache.deserializeJsonFallback(parser, output.toByteArray(), N.typeOf(Timestamp[].class)));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "[]", "[500]", "[500, -1]", "[500, 1000000000]", "[501, 0]", "[500, null]", "[500, 0.3]", "[500, \"0\"]", "[500.5, 0]",
            "[+500, 1]", "[0500, 1]", "[-0500, 1]", "[500L, 1]", "[500, 01]", "[500, +1]", "[500, 1L]", "[500, 1e0]", "[500, 1.0]", "[- 500, 0]", "[500 1]",
            "[500, 1", "[500, 1]x", "[500, 4294967296]", "[9223372036854776500, 0]", "[-9223372036854776500, 0]" })
    void jsonTimestampRejectsInvalidComponents(final String json) {
        final var parser = ParserFactory.createJsonParser();
        assertThrows(IllegalArgumentException.class,
                () -> AbstractOffHeapCache.deserializeJsonFallback(parser, json.getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp.class)));
        assertThrows(IllegalArgumentException.class,
                () -> AbstractOffHeapCache.deserializeJsonFallback(parser, ("[" + json + "]").getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp[].class)));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[\"\"]", "[,]", "[[500, 1],]", "[1]", "[\"[500, 1]\"]", "[null", "[nul]", "[nuLl]", "[nUll]", "[nullx]", "[null []]",
            "[null] []" })
    void jsonTimestampArrayRejectsMissingAndNonArrayElements(final String json) {
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(ParserFactory.createJsonParser(),
                json.getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp[].class)));
    }

    @Test
    void jsonNestedTimestampArrayRejectsTruncatedTrailingComma() {
        assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache.deserializeJsonFallback(ParserFactory.createJsonParser(),
                "[[1,".getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp[][].class)));
    }

    @Test
    void jsonTimestampArrayPreservesExplicitNullsAndEmptyArrays() {
        final var parser = ParserFactory.createJsonParser();
        assertArrayEquals(new Timestamp[0],
                (Timestamp[]) AbstractOffHeapCache.deserializeJsonFallback(parser, "[]".getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp[].class)));
        final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-1, 1));
        assertArrayEquals(new Timestamp[] { null, precise, null }, (Timestamp[]) AbstractOffHeapCache.deserializeJsonFallback(parser,
                " [ null,\t[-500, 1],\r\nnull ] ".getBytes(StandardCharsets.UTF_8), N.typeOf(Timestamp[].class)));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "1L", "+1", "01", "-01", "0.5", "1e3", "\"5\"", "9223372036854775808", "-9223372036854775809", "10000000000000000000", "- 1",
            "1 2", "-", "\uFF11" })
    void jsonDatesRejectInvalidEpochMilliseconds(final String json) {
        final var parser = ParserFactory.createJsonParser();
        for (final Class<?> type : List.of(Date.class, java.sql.Date.class, java.sql.Time.class)) {
            assertThrows(IllegalArgumentException.class,
                    () -> AbstractOffHeapCache.deserializeJsonFallback(parser, json.getBytes(StandardCharsets.UTF_8), N.typeOf(type)), type.getTypeName());
        }
    }

    @Test
    void jsonDateFallbackRejectsMissingTopLevelValues() {
        final var parser = ParserFactory.createJsonParser();
        for (final Class<?> type : List.of(Date.class, java.sql.Date.class, java.sql.Time.class, Timestamp.class, Timestamp[].class)) {
            assertThrows(IllegalArgumentException.class,
                    () -> AbstractOffHeapCache.deserializeJsonFallback(parser, "null".getBytes(StandardCharsets.UTF_8), N.typeOf(type)), type.getTypeName());
        }
    }

    // Time arrays

    @Test
    void jsonTimeArraysReadLegacyEpochMilliseconds() {
        final byte[] bytes = "[[-1, null, 0], null, []]".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(new Instant[][] { { Instant.ofEpochMilli(-1), null, Instant.EPOCH }, null, {} },
                (Instant[][]) AbstractOffHeapCache.deserializeJsonFallback(ParserFactory.createJsonParser(), bytes, N.typeOf(Instant[][].class)));
    }

    @Test
    void jsonFallbackPreservesNanosecondsOffsetAndRegionInTimeArrays() throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                final Instant precise = Instant.ofEpochSecond(-1, 999_999_999);
                for (final Object[] values : List.of(new Instant[] { precise, null },
                        new OffsetDateTime[] { precise.atOffset(ZoneOffset.ofHoursMinutes(5, 45)) },
                        new ZonedDateTime[] { precise.atZone(ZoneId.of("America/New_York")), null },
                        new Instant[][] { { Instant.MIN, null, Instant.MAX }, null, {} })) {
                    assertTrue(cache.put("times", values));
                    final Object restored = cache.getOrNull("times");
                    assertEquals(values.getClass(), restored.getClass());
                    assertArrayEquals(values, (Object[]) restored);
                    cache.clear(); // The next value may need a different slot size in this one-segment cache.
                }
            } finally {
                cache.close();
            }
        }
    }

    // Enums, collections and maps

    @ParameterizedTest
    @ValueSource(strings = { "", "\"SECONDS\", \"MINUTES\"" })
    void jsonEnumFallbackRejectsAnythingOtherThanOneToken(final String json) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache
                .deserializeJsonFallback(ParserFactory.createJsonParser(), json.getBytes(StandardCharsets.UTF_8), N.typeOf(TimeUnit.class)));
        assertTrue(failure.getMessage().contains("Expected a single JSON enum token"));
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void jsonFallbackResolvesConstantBodyEnumSubclassDirectly() {
        final Class<?> subclass = ConstantBodyEnum.ALPHA.getClass();
        assertFalse(subclass.isEnum());
        final var parser = ParserFactory.createJsonParser();
        final byte[] payload = "\"ALPHA\"".getBytes(StandardCharsets.UTF_8);
        assertEquals(ConstantBodyEnum.ALPHA, AbstractOffHeapCache.deserializeJsonFallback(parser, payload, N.typeOf(subclass)));

        final Type<?> subclassType = Mockito.mock(Type.class);
        Mockito.doReturn(subclass).when(subclassType).javaType();
        assertEquals(ConstantBodyEnum.ALPHA, AbstractOffHeapCache.deserializeJsonFallback(parser, payload, subclassType));
    }

    @Test
    void jsonFallbackReturnsAlreadyTypedStandInArrayWithoutCopying() {
        final Parser<?, ?> parser = Mockito.mock(Parser.class);
        final SequencedSet<?>[] expected = new SequencedSet<?>[0];
        Mockito.doReturn(expected).when(parser).deserialize(Mockito.any(InputStream.class), Mockito.eq(LinkedHashSet[].class));

        final Object restored = AbstractOffHeapCache.deserializeJsonFallback(parser, "[]".getBytes(StandardCharsets.UTF_8), N.typeOf(SequencedSet[].class));
        assertSame(expected, restored);
    }

    @Test
    void jsonFallbackMapsPublicNestedAndNonPublicInterfaceJdkContainers() throws Exception {
        final var parser = ParserFactory.createJsonParser();
        final Set<String> keySetView = ConcurrentHashMap.newKeySet();
        keySetView.add("a");
        final Object restoredKeySet = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(keySetView).getBytes(StandardCharsets.UTF_8),
                N.typeOf(keySetView.getClass()));
        assertEquals(LinkedHashSet.class, restoredKeySet.getClass());
        assertEquals(Set.of("a"), restoredKeySet);

        final Class<?> stableList = Class.forName("java.util.ImmutableCollections$StableList");
        final Object restoredStableList = AbstractOffHeapCache.deserializeJsonFallback(parser, "[\"a\"]".getBytes(StandardCharsets.UTF_8),
                N.typeOf(stableList));
        assertEquals(ArrayList.class, restoredStableList.getClass());
        assertEquals(List.of("a"), restoredStableList);
    }

    @Test
    void jsonFallbackPreservesPublicCollectionTypesAndClassicInterfaceArrays() {
        final var parser = ParserFactory.createJsonParser();
        final ArrayList<String> list = new ArrayList<>(List.of("b", "a"));
        final Object restoredList = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(list).getBytes(StandardCharsets.UTF_8),
                N.typeOf(ArrayList.class));
        assertEquals(ArrayList.class, restoredList.getClass());
        assertEquals(list, restoredList);

        final List<?>[] lists = { List.of("second"), List.of("first") };
        final Object restoredArray = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(lists).getBytes(StandardCharsets.UTF_8),
                N.typeOf(List[].class));
        assertEquals(List[].class, restoredArray.getClass());
        assertArrayEquals(lists, (List<?>[]) restoredArray);
    }

    @Test
    void jsonFallbackPreservesArraysOfAbstractCollectionTypes() {
        final var parser = ParserFactory.createJsonParser();
        final AbstractSequentialList<?>[][] lists = { { new LinkedList<>(Arrays.asList("first", null, "last")), null }, null, {} };
        final Object restoredLists = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(lists).getBytes(StandardCharsets.UTF_8),
                N.typeOf(lists.getClass()));
        assertEquals(lists.getClass(), restoredLists.getClass());
        assertArrayEquals(lists, (AbstractSequentialList<?>[][]) restoredLists);

        final AbstractQueue<?>[] queues = { new LinkedBlockingQueue<>(List.of("second", "first")), null };
        final Object restoredQueues = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(queues).getBytes(StandardCharsets.UTF_8),
                N.typeOf(queues.getClass()));
        assertEquals(queues.getClass(), restoredQueues.getClass());
        final AbstractQueue<?>[] copy = (AbstractQueue<?>[]) restoredQueues;
        assertEquals(List.of("second", "first"), new ArrayList<>(copy[0]));
        assertNull(copy[1]);
    }

    @Test
    void jsonFallbackPreservesQueueElementsAndLinkedListInterfaces() {
        final var parser = ParserFactory.createJsonParser();
        final LinkedList<String> list = new LinkedList<>(Arrays.asList("a", null, "b"));
        final Queue<String> checked = Collections.checkedQueue(list, String.class);
        final Object restoredQueue = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(checked).getBytes(StandardCharsets.UTF_8),
                N.typeOf(checked.getClass()));
        assertEquals(list, new ArrayList<>((Queue<?>) restoredQueue));

        final LinkedList<String> reversed = list.reversed();
        final Object restoredView = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(reversed).getBytes(StandardCharsets.UTF_8),
                N.typeOf(reversed.getClass()));
        assertEquals(reversed, restoredView);
        assertEquals("b", ((Deque<?>) restoredView).getFirst());
    }

    @Test
    void jsonFallbackPreservesSortedAndConcurrentViewContracts() {
        final var parser = ParserFactory.createJsonParser();
        final NavigableSet<String> set = Collections.unmodifiableNavigableSet(new TreeSet<>(List.of("b", "a")));
        final NavigableMap<String, String> map = Collections.unmodifiableNavigableMap(new TreeMap<>(Map.of("a", "first", "b", "second")));
        final ConcurrentNavigableMap<String, String> subMap = new ConcurrentSkipListMap<>(map).tailMap("b", true);

        final Object restoredSet = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(set).getBytes(StandardCharsets.UTF_8),
                N.typeOf(set.getClass()));
        assertEquals(set, restoredSet);
        assertEquals("a", ((NavigableSet<?>) restoredSet).first());

        final Object restoredMap = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(map).getBytes(StandardCharsets.UTF_8),
                N.typeOf(map.getClass()));
        assertEquals(map, restoredMap);
        assertEquals("b", ((NavigableMap<?, ?>) restoredMap).lastKey());

        final Object restoredSubMap = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(subMap).getBytes(StandardCharsets.UTF_8),
                N.typeOf(subMap.getClass()));
        assertEquals(subMap, restoredSubMap);
        assertEquals("b", ((ConcurrentNavigableMap<?, ?>) restoredSubMap).firstKey());
    }

    @Test
    void missingKryoFallsBackToJsonForObjectRoundTrips() throws Exception {
        final Object jsonParser = ParserFactory.createJsonParser();
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertSame(jsonParser.getClass(), classes.field("JSON_PARSER").get(null).getClass());
                assertTrue(cache.put("key", "a value with \"quotes\""));
                assertEquals("a value with \"quotes\"", cache.getOrNull("key"));

                assertTrue(cache.put("enum", TimeUnit.SECONDS));
                assertEquals(TimeUnit.SECONDS, cache.getOrNull("enum"));

                assertTrue(cache.put("bodyEnum", ConstantBodyEnum.ALPHA));
                assertEquals(ConstantBodyEnum.ALPHA, cache.getOrNull("bodyEnum"));

                assertTrue(cache.put("list", List.of("a", "b")));
                assertEquals(List.of("a", "b"), cache.getOrNull("list"));

                assertTrue(cache.put("set", Set.of("x", "y")));
                assertEquals(Set.of("x", "y"), cache.getOrNull("set"));

                assertTrue(cache.put("map", Map.of("k1", "v1")));
                assertEquals(Map.of("k1", "v1"), cache.getOrNull("map"));

                // Regression: the JSON writer emits an enum constant's JSON name, which Enum.valueOf
                // (constant names only) rejected on read after a successful put.
                assertTrue(cache.put("aliasedEnum", AliasedEnum.ORIGINAL));
                assertEquals(AliasedEnum.ORIGINAL, cache.getOrNull("aliasedEnum"));
                assertTrue(cache.put("unaliasedEnum", AliasedEnum.PLAIN));
                assertEquals(AliasedEnum.PLAIN, cache.getOrNull("unaliasedEnum"));

                // Regression: plain Collection wrappers were not mapped to an instantiable type, so
                // the read failed with "no default constructor" after a successful put.
                assertTrue(cache.put("unmodifiableCollection", Collections.unmodifiableCollection(new ArrayList<>(List.of("a", "b")))));
                assertEquals(List.of("a", "b"), new ArrayList<>((Collection<?>) cache.getOrNull("unmodifiableCollection")));
                assertTrue(cache.put("synchronizedCollection", Collections.synchronizedCollection(new ArrayList<>(List.of("c")))));
                assertEquals(List.of("c"), new ArrayList<>((Collection<?>) cache.getOrNull("synchronizedCollection")));

                // Documented limitation: only the top-level type is restored, so elements come back
                // in their JSON-native form.
                assertTrue(cache.put("enumSet", EnumSet.of(TimeUnit.SECONDS)));
                assertEquals(Set.of("SECONDS"), cache.getOrNull("enumSet"));
                // Regression: classes the parser cannot instantiate were written fine but failed to read
                // back, top-level (EnumMap: no enum key type) or as an array's component type (abstract
                // EnumSet). They come back as their standard interface types.
                final EnumMap<TimeUnit, String> enumMap = new EnumMap<>(TimeUnit.class);
                enumMap.put(TimeUnit.SECONDS, "s");
                assertTrue(cache.put("enumMap", enumMap));
                assertEquals(Map.of("SECONDS", "s"), cache.getOrNull("enumMap"));
                assertTrue(cache.put("enumSetArray", new EnumSet<?>[] { EnumSet.of(TimeUnit.SECONDS) }));
                final Object enumSets = cache.getOrNull("enumSetArray");
                assertEquals(LinkedHashSet[].class, enumSets.getClass(), "a LinkedHashSet does not fit EnumSet[], so the array is read as is");
                assertEquals(List.of(Set.of("SECONDS")), Arrays.asList((Set<?>[]) enumSets));

                // Regression: an array declared with a collection or map interface newer than the classic
                // ones was written fine but failed to read back. It is now read through a class
                // implementing that interface (keeping insertion order) and copied back into an array of
                // the declared type: a narrower ArrayList[] rejected other implementations with
                // ArrayStoreException.
                assertTrue(cache.put("sequencedSets", new SequencedSet<?>[] { new LinkedHashSet<>(List.of("b", "a")) }));
                final Object sequencedSets = cache.getOrNull("sequencedSets");
                assertEquals(SequencedSet[].class, sequencedSets.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((SequencedSet<?>[]) sequencedSets)[0]));

                assertTrue(cache.put("sequencedCollections", new SequencedCollection<?>[] { new ArrayList<>(List.of("b", "a")) }));
                final Object sequencedCollections = cache.getOrNull("sequencedCollections");
                assertEquals(SequencedCollection[].class, sequencedCollections.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((SequencedCollection<?>[]) sequencedCollections)[0]));
                ((SequencedCollection<?>[]) sequencedCollections)[0] = new LinkedList<>(List.of("c")); // no ArrayStoreException

                assertTrue(cache.put("nestedSequencedSets", new SequencedSet<?>[][] { { new LinkedHashSet<>(List.of("x")) } }));
                final Object nestedSequencedSets = cache.getOrNull("nestedSequencedSets");
                assertEquals(SequencedSet[][].class, nestedSequencedSets.getClass());
                assertEquals(SequencedSet[].class, ((Object[]) nestedSequencedSets)[0].getClass());
                assertEquals(Set.of("x"), ((SequencedSet<?>[][]) nestedSequencedSets)[0][0]);

                final LinkedHashMap<String, String> ordered = new LinkedHashMap<>();
                ordered.put("b", "1");
                ordered.put("a", "2");
                assertTrue(cache.put("sequencedMaps", new SequencedMap<?, ?>[] { ordered }));
                final Object sequencedMaps = cache.getOrNull("sequencedMaps");
                assertEquals(SequencedMap[].class, sequencedMaps.getClass());
                assertEquals(ordered, ((SequencedMap<?, ?>[]) sequencedMaps)[0]);
                assertEquals(List.of("b", "a"), new ArrayList<>(((SequencedMap<?, ?>[]) sequencedMaps)[0].keySet()));

                assertTrue(cache.put("transferQueues", new TransferQueue<?>[] { new LinkedTransferQueue<>(List.of("b", "a")) }));
                final Object transferQueues = cache.getOrNull("transferQueues");
                assertEquals(TransferQueue[].class, transferQueues.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((TransferQueue<?>[]) transferQueues)[0]));

                // Regression: JDK classes the parser cannot instantiate were read as their bare interface,
                // which the parser builds as a HashMap/HashSet/LinkedList: iteration order was lost, and
                // a value declared as a SequencedMap, SequencedSet or BlockingQueue failed with
                // ClassCastException. They now read as a class implementing all of their interfaces.
                final LinkedHashMap<String, String> insertionOrdered = new LinkedHashMap<>();
                insertionOrdered.put("b", "1");
                insertionOrdered.put("a", "2");
                assertTrue(cache.put("unmodifiableMap", Collections.unmodifiableMap(insertionOrdered)));
                final Object unmodifiableMap = cache.getOrNull("unmodifiableMap");
                assertTrue(unmodifiableMap instanceof LinkedHashMap<?, ?>, String.valueOf(unmodifiableMap.getClass()));
                assertEquals(List.of("b", "a"), new ArrayList<>(((Map<?, ?>) unmodifiableMap).keySet()));

                assertTrue(cache.put("sequencedMap", Collections.unmodifiableSequencedMap(insertionOrdered)));
                assertTrue(cache.getOrNull("sequencedMap") instanceof SequencedMap<?, ?>);

                assertTrue(cache.put("keySet", insertionOrdered.keySet()));
                final Object keySet = cache.getOrNull("keySet");
                assertTrue(keySet instanceof SequencedSet<?>, String.valueOf(keySet.getClass()));
                assertEquals(List.of("b", "a"), new ArrayList<>((Set<?>) keySet));

                final ArrayBlockingQueue<String> bounded = new ArrayBlockingQueue<>(2);
                bounded.add("x");
                assertTrue(cache.put("blockingQueue", bounded));
                final Object blockingQueue = cache.getOrNull("blockingQueue");
                assertTrue(blockingQueue instanceof BlockingQueue<?>, String.valueOf(blockingQueue.getClass()));
                assertEquals(List.of("x"), new ArrayList<>((Collection<?>) blockingQueue));

                // ...while an array keeps its component type.
                assertTrue(cache.put("enumArray", new TimeUnit[] { TimeUnit.SECONDS }));
                assertArrayEquals(new TimeUnit[] { TimeUnit.SECONDS }, (TimeUnit[]) cache.getOrNull("enumArray"));
            } finally {
                cache.close();
            }
        }
    }

    // Custom callbacks

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void singleCustomJsonCallbackUsesThePlainParserFormat(final boolean customWriter) throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final AtomicInteger calls = new AtomicInteger();
            final var parser = ParserFactory.createJsonParser();
            final Cache<String, Object> cache = classes.newCacheWithSingleCallback(customWriter, parser, calls);
            try {
                assertRawValuesRoundTrip(cache);
                assertEquals(0, calls.get());
                // A string that looks like a JSON array must not gain or lose a wrapper.
                for (final Object value : List.of("plain", "", "[\"item\"]", new Date(12_000L), new Timestamp(12_345L))) {
                    assertTrue(cache.put("key", value));
                    assertEquals(value, cache.getOrNull("key"));
                }
                final Timestamp[] values = { new Timestamp(12_345L), null };
                assertTrue(cache.put("key", values));
                assertArrayEquals(values, (Timestamp[]) cache.getOrNull("key"));

                // A single callback opts into the ordinary parser's array format in both directions.
                for (final Object[] source : List.of(new Timestamp[][] { { Timestamp.from(Instant.ofEpochSecond(12, 345_678_901)) }, null },
                        new u.Nullable<?>[] { u.Nullable.of(null), u.Nullable.empty(), null })) {
                    final ByteArrayOutputStream output = new ByteArrayOutputStream();
                    parser.serialize(source, output);
                    final Object[] expected = parser.deserialize(new ByteArrayInputStream(output.toByteArray()), source.getClass());
                    assertTrue(cache.put("key", source));
                    assertArrayEquals(expected, (Object[]) cache.getOrNull("key"));
                }
                assertEquals(8, calls.get());
            } finally {
                cache.close();
            }
        }
    }

    // Fixtures

    enum AliasedEnum {
        @JsonXmlField(name = "renamed")
        ORIGINAL, PLAIN
    }

    enum ConstantBodyEnum {
        ALPHA {
            @Override
            public String toString() {
                return super.toString();
            }
        }
    }
}
