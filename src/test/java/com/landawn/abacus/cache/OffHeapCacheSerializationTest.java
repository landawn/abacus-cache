/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.Objectory;
import com.landawn.abacus.util.Strings;

/** Default Kryo codecs, array sizing and failures in custom serialization callbacks. */
class OffHeapCacheSerializationTest {

    // Default Kryo codecs

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void kryoDateSubclassesUseTheRecordedTypeAndDefaultDatePrecision(final OffHeapBackend backend) {
        final java.util.Date date = new java.util.Date(12345L) {
        };
        final ExtendedTimestamp timestamp = new ExtendedTimestamp();
        timestamp.setNanos(123_456_789);
        final Timestamp millis = new Timestamp(timestamp.getTime());
        final AbstractOffHeapCache<String, Object> cache = backend.create(2, 0);
        try {
            assertTrue(cache.put("date", date));
            assertTrue(cache.put("timestamp", timestamp));
            assertTrue(cache.put("array", new ExtendedTimestamp[] { timestamp, null }));
            final Object restoredDate = cache.getOrNull("date");
            final Object restoredTimestamp = cache.getOrNull("timestamp");
            assertEquals(java.util.Date.class, restoredDate.getClass());
            assertEquals(date, restoredDate);
            assertEquals(Timestamp.class, restoredTimestamp.getClass());
            assertEquals(millis, restoredTimestamp);
            // Kryo can reconstruct the subclass array, but the exact Timestamp
            // registration does not apply to elements of the subclass.
            assertArrayEquals(new Timestamp[] { millis, null }, (ExtendedTimestamp[]) cache.getOrNull("array"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void defaultCodecPreservesTimestampPrecisionAndUuidAcrossTiers(final OffHeapBackend backend) {
        for (final boolean disk : new boolean[] { false, true }) {
            final AbstractOffHeapCache<String, Object> cache = disk ? backend.createDiskCache(newInMemoryStore(new ConcurrentHashMap<>()), new AtomicBoolean())
                    : backend.create(2, 0);
            try {
                final Timestamp beforeEpoch = Timestamp.from(Instant.ofEpochSecond(-12, 123_456_789));
                final Timestamp[] timestamps = { beforeEpoch, null, new Timestamp(Long.MIN_VALUE), Timestamp.from(Instant.ofEpochSecond(0, 1)) };
                final UUID id = new UUID(Long.MIN_VALUE, Long.MAX_VALUE);

                assertTrue(cache.put("timestamp", beforeEpoch));
                assertTrue(cache.put("timestamps", timestamps));
                assertTrue(cache.put("id", id));
                assertEquals(disk ? 3 : 0, cache.stats().sizeOnDisk());
                assertEquals(beforeEpoch, cache.getOrNull("timestamp"));
                assertArrayEquals(timestamps, (Timestamp[]) cache.getOrNull("timestamps"));
                assertEquals(id, cache.getOrNull("id"));
                assertEquals(disk ? 3 : 0, cache.stats().hitCountFromDisk());
            } finally {
                cache.close();
            }
        }
    }

    // Serialization limits and custom codecs

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void impossibleFixedWidthArraySkipsTheSerializationBuffer(final OffHeapBackend backend) {
        final int capacity = 2 * AbstractOffHeapCache.SEGMENT_SIZE;
        final AbstractOffHeapCache<String, Object> cache = backend.create(2, 0);
        try {
            final double[] first = { 1.25 };
            assertTrue(cache.put("key", first));
            try (MockedStatic<Objectory> buffers = Mockito.mockStatic(Objectory.class, Mockito.CALLS_REAL_METHODS)) {
                // The elements alone fill the region. Kryo also needs to store the length.
                assertFalse(cache.put("key", new double[capacity / Double.BYTES]));
                // The two spare bytes are insufficient for the three-byte length prefix.
                assertFalse(cache.put("key", new short[capacity / Short.BYTES - 1]));
                buffers.verify(Objectory::createByteArrayOutputStream, Mockito.never());
            }
            assertArrayEquals(first, (double[]) cache.getOrNull("key"));
            cache.clear();

            // A typed boolean array of this length fills the region exactly.
            final boolean[] exact = new boolean[capacity - 3];
            assertTrue(cache.put("exact", exact));
            assertArrayEquals(exact, (boolean[]) cache.getOrNull("exact"));
            cache.clear();

            // Kryo writes variable-length integers. This array fits despite its raw size.
            final int[] compressible = new int[capacity / Integer.BYTES];
            assertTrue(cache.put("ints", compressible));
            assertArrayEquals(compressible, (int[]) cache.getOrNull("ints"));
        } finally {
            cache.close();
        }
    }

    @Test
    void oversizedKryoArrayStillReachesTheSelectorAndDiskStore() {
        final double[] values = new double[AbstractOffHeapCache.SEGMENT_SIZE / Double.BYTES];
        final AtomicInteger reportedSize = new AtomicInteger();
        final OffHeapCache<String, double[]> selected = OffHeapCache.<String, double[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .storeSelector((key, value, size) -> {
                    reportedSize.set(size);
                    return 1;
                })
                .build();
        try {
            assertFalse(selected.put("key", values));
            assertTrue(reportedSize.get() > AbstractOffHeapCache.SEGMENT_SIZE);
        } finally {
            selected.close();
        }

        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapCache<String, double[]> spilling = OffHeapCache.<String, double[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(disk))
                .build();
        try {
            assertTrue(spilling.put("key", values));
            assertEquals(reportedSize.get(), disk.get("key").length);
            assertArrayEquals(values, spilling.getOrNull("key"));
        } finally {
            spilling.close();
        }
    }

    @Test
    void customKryoArraySerializerCanFitAnOtherwiseOversizedValue() {
        final var parser = ParserFactory.createKryoParser();
        parser.register(double[].class, new Serializer<double[]>() {
            @Override
            public void write(final Kryo kryo, final Output output, final double[] value) {
                output.writeInt(value.length);
            }

            @Override
            public double[] read(final Kryo kryo, final Input input, final Class<? extends double[]> type) {
                return new double[input.readInt()];
            }
        });
        try (MockedStatic<CacheKryo> codecs = Mockito.mockStatic(CacheKryo.class, Mockito.CALLS_REAL_METHODS)) {
            codecs.when(CacheKryo::sharedParser).thenReturn(parser);
            final AbstractOffHeapCache<String, double[]> cache = OffHeapBackend.UNSAFE.create(1, 0);
            try {
                final double[] zeros = new double[AbstractOffHeapCache.SEGMENT_SIZE / Double.BYTES];
                assertTrue(cache.put("zeros", zeros));
                assertArrayEquals(zeros, cache.getOrNull("zeros"));
            } finally {
                cache.close();
            }
        }
    }

    /**
     * A throwing serializer propagates its exception out of {@code put()}, and the pooled
     * serialization buffer is recycled exactly once on that path: many serialization failures
     * interleaved with successful puts/gets must leave the shared buffer pool intact (a leaked or
     * doubly recycled buffer could hand a still-referenced array to a later put), so every
     * interleaved normal put/get round-trips.
     */
    @Test
    void putSerializerThrowsPropagatesAndCacheStaysUsable() {
        final OffHeapCache<String, String> c = OffHeapCache.<String, String> builder().capacityInMB(8).evictDelay(0).serializer((v, os) -> {
            if (v.startsWith("BOOM")) {
                throw new IllegalStateException("serialization failed for: " + v);
            }
            final byte[] b = v.getBytes(StandardCharsets.UTF_8);
            os.write(b, 0, b.length);
        }).deserializer((bytes, type) -> new String(bytes, StandardCharsets.UTF_8)).build();

        try {
            for (int i = 0; i < 300; i++) {
                final int n = i;
                // A throwing serializer must propagate its exception out of put()...
                assertThrows(IllegalStateException.class, () -> c.put("BOOM" + n, "BOOM" + n));
                // ...without corrupting the cache or the shared buffer pool: a normal put/get
                // must still round-trip on every iteration.
                assertTrue(c.put("ok" + n, "value" + n));
                assertEquals("value" + n, c.get("ok" + n).orElse(null));
            }
        } finally {
            c.close();
        }
    }

    // Deserialization failures

    /** A deserializer that throws does not count as a hit in either memory or disk tier. */
    @Test
    void throwingDeserializerDoesNotIncrementHitCount() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> "disk".equals(k) ? 2 : 1)
                .serializer((value, output) -> {
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> {
                    throw new IllegalStateException("corrupt payload");
                })
                .build();
        try {
            assertTrue(cache.put("mem", "v1"));
            assertTrue(cache.put("disk", "v2"));

            assertThrows(IllegalStateException.class, () -> cache.getOrNull("mem"));
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("disk"));

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0L, stats.hitCount());
            assertEquals(0L, stats.hitCountFromDisk());
            assertEquals(0L, stats.getCount());
        } finally {
            cache.close();
        }
    }

    /** A failed custom deserialization is not a successful disk hit. */
    @Test
    void throwingDeserializerDoesNotIncrementDiskHitCount() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();

        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> 2)
                .statsTimeOnDisk(true)
                .serializer((value, output) -> {
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> {
                    throw new IllegalStateException("cannot deserialize");
                })
                .build();
        try {
            assertTrue(cache.put("k", "value"));
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
            assertEquals(0L, cache.stats().hitCountFromDisk());
        } finally {
            cache.close();
        }
    }

    @Test
    void memoryDeserializerReturningNullFailsForSingleAndMultiSlotValues() {
        final OffHeapCache<String, String> memoryCache = OffHeapCache.<String, String> builder()
                .capacityInMB(2)
                .maxBlockSizeInBytes(1024)
                .evictDelay(0)
                .serializer((value, output) -> {
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> null)
                .build();

        try {
            assertTrue(memoryCache.put("single", "small"));
            assertTrue(memoryCache.put("multi", Strings.repeat("x", 2048)));

            final IllegalStateException singleFailure = assertThrows(IllegalStateException.class, () -> memoryCache.getOrNull("single"));
            final IllegalStateException multiFailure = assertThrows(IllegalStateException.class, () -> memoryCache.getOrNull("multi"));
            assertTrue(singleFailure.getMessage().contains("deserializer returned null"));
            assertTrue(multiFailure.getMessage().contains("deserializer returned null"));
        } finally {
            memoryCache.close();
        }
    }

    @Test
    void diskDeserializerReturningNullIsReportedAsConfigurationFailure() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, String> diskCache = OffHeapCache.<String, String> builder().capacityInMB(1).evictDelay(0).serializer((value, output) -> {
            final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            output.write(bytes, 0, bytes.length);
        }).deserializer((bytes, type) -> null).offHeapStore(inMemoryStore).storeSelector((key, value, size) -> 2).build();

        try {
            assertTrue(diskCache.put("key", "value"));

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> diskCache.getOrNull("key"));
            assertTrue(failure.getMessage().contains("deserializer returned null"));
            assertTrue(diskCache.containsKey("key"), "valid stored bytes must not be discarded as though they were missing");
            assertEquals(0L, diskCache.stats().hitCountFromDisk(), "a value that was not reconstructed is not a successful disk hit");
        } finally {
            diskCache.close();
        }
    }

    // Fixtures

    public static final class ExtendedTimestamp extends Timestamp {
        private static final long serialVersionUID = 1L;

        public ExtendedTimestamp() {
            super(0);
        }
    }
}
