/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.ehcache.CacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ExpiryPolicyBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.builders.WriteBehindConfigurationBuilder;
import org.ehcache.config.units.MemoryUnit;
import org.ehcache.impl.internal.TimeSourceConfiguration;
import org.ehcache.spi.copy.Copier;
import org.ehcache.spi.loaderwriter.CacheLoaderWriter;
import org.ehcache.spi.loaderwriter.CacheLoadingException;
import org.ehcache.spi.loaderwriter.CacheWritingException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;

class EhcacheTest {

    // Construction

    @Test
    void constructorNullCache() {
        assertThrows(IllegalArgumentException.class, () -> new Ehcache<String, String>(null));
    }

    // Reads and loading

    @Test
    void getOrNull() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("k", "v", 0, 0);
            assertEquals("v", wrapper.getOrNull("k"));
            assertNull(wrapper.getOrNull("missing"));
        } finally {
            cm.close();
        }
    }

    /**
     * Regression coverage for the asymmetric null-key handling defect.
     *
     * <p>Before the fix {@link Ehcache#put(Object, Object, long, long)} and
     * {@code putIfAbsent} rejected null keys with {@code IllegalArgumentException}, but the
     * read-side methods ({@link Ehcache#getOrNull(Object)}, {@link Ehcache#remove(Object)},
     * {@link Ehcache#containsKey(Object)}) delegated straight to Ehcache 3, which raises an
     * unrelated {@code NullPointerException}. The fix harmonises the contract so every key-taking
     * operation rejects nulls with the same {@code IllegalArgumentException}.
     */
    @Test
    void getOrNullNullKey() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.getOrNull(null));
        } finally {
            cm.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void loaderFailuresPropagateThroughDirectAndOptionalReads() throws Exception {
        final CacheLoaderWriter<String, String> loader = mock(CacheLoaderWriter.class);
        final Exception failure = new Exception("loader unavailable");
        when(loader.load("direct")).thenThrow(failure);
        when(loader.load("optional")).thenThrow(failure);

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final org.ehcache.Cache<String, String> underlying = manager.createCache("failedReadThrough",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10)).withLoaderWriter(loader));
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            try {
                assertSame(failure, assertThrows(CacheLoadingException.class, () -> wrapper.getOrNull("direct")).getCause());
                assertSame(failure, assertThrows(CacheLoadingException.class, () -> wrapper.get("optional")).getCause());
                assertFalse(underlying.containsKey("direct"));
                assertFalse(underlying.containsKey("optional"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingEntriesAreLoadedByDirectAndOptionalReads() throws Exception {
        final CacheLoaderWriter<String, String> loader = mock(CacheLoaderWriter.class);
        when(loader.load("direct")).thenReturn("loaded-direct");
        when(loader.load("optional")).thenReturn("loaded-optional");

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final org.ehcache.Cache<String, String> underlying = manager.createCache("readThrough",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10)).withLoaderWriter(loader));
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            try {
                assertFalse(underlying.containsKey("direct"));
                assertFalse(underlying.containsKey("optional"));
                // containsKey never consults the loader: the single load verified below comes from getOrNull.
                assertFalse(wrapper.containsKey("direct"));

                assertEquals("loaded-direct", wrapper.getOrNull("direct"));
                assertEquals("loaded-optional", wrapper.get("optional").orElse(null));
                assertTrue(underlying.containsKey("direct"));
                assertTrue(underlying.containsKey("optional"));
                verify(loader).load("direct");
                verify(loader).load("optional");
            } finally {
                wrapper.close();
            }
        }
    }

    // Bulk reads and write-through

    @Test
    void bulkOpsBatchedWriteBehindWriterReceivesMultiKeyBatches() throws Exception {
        // One stripe and a batch size equal to each call's key count: each batch is submitted as soon as it
        // fills (the one-minute max delay never elapses), so every call's keys arrive in a single callback.
        final RecordingWriter writer = new RecordingWriter(2);

        assertEquals(Arrays.asList("deleteAll [x, y, z]", "writeAll [a, b, c]"), runBulkWritesThroughWriter(writer,
                heapConfig().withService(WriteBehindConfigurationBuilder.newBatchedWriteBehindConfiguration(1, TimeUnit.MINUTES, 3).concurrencyLevel(1))));
    }

    @Test
    void bulkOpsUnbatchedWriteBehindWriterReceivesIndividualWritesAndDeletes() throws Exception {
        final RecordingWriter writer = new RecordingWriter(6);

        assertEquals(Arrays.asList("delete x", "delete y", "delete z", "write a", "write b", "write c"),
                runBulkWritesThroughWriter(writer, heapConfig().withService(WriteBehindConfigurationBuilder.newUnBatchedWriteBehindConfiguration())));
    }

    @Test
    void bulkOpsWriteThroughWriterReceivesOneBulkCallPerKey() throws Exception {
        final RecordingWriter writer = new RecordingWriter(6);

        assertEquals(Arrays.asList("deleteAll [x]", "deleteAll [y]", "deleteAll [z]", "writeAll [a]", "writeAll [b]", "writeAll [c]"),
                runBulkWritesThroughWriter(writer, heapConfig()));
    }

    @Test
    void getAll() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("a", "1", 0, 0);
            wrapper.put("b", "2", 0, 0);

            final Set<String> keys = new HashSet<>();
            keys.add("a");
            keys.add("b");
            final Map<String, String> got = wrapper.getAll(keys);
            assertEquals("1", got.get("a"));
            assertEquals("2", got.get("b"));
        } finally {
            cm.close();
        }
    }

    /**
     * The heavily documented null-inclusion shape: an absent key appears in the result mapped to
     * {@code null} (so {@code containsKey} on the result is true) rather than being omitted.
     */
    @Test
    void getAllAbsentKeyMappedToNull() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("present", "1", 0, 0);

            final Set<String> keys = new HashSet<>();
            keys.add("present");
            keys.add("missing");
            final Map<String, String> got = wrapper.getAll(keys);

            assertEquals("1", got.get("present"));
            assertTrue(got.containsKey("missing"), "an absent key must appear in the result");
            assertNull(got.get("missing"), "an absent key must be mapped to null");
        } finally {
            cm.close();
        }
    }

    /** Pins the documented read-only caveat: Ehcache answers an empty key set with an immutable empty map. */
    @Test
    void getAllEmptyKeysReturnsImmutableEmptyMap() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            final Map<String, String> got = wrapper.getAll(Collections.emptySet());

            assertTrue(got.isEmpty());
            assertThrows(UnsupportedOperationException.class, () -> got.put("k", "v"));
        } finally {
            cm.close();
        }
    }

    @Test
    void getAllBatchedWriteBehindPendingDeleteAnsweredWithoutLoader() throws Exception {
        final RecordingWriter loader = new RecordingWriter(0);

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            // A batch size of 10 and a one-minute max delay keep the single delete queued for the whole test.
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("pendingDeleteReads", heapConfig().withLoaderWriter(loader)
                    .withService(WriteBehindConfigurationBuilder.newBatchedWriteBehindConfiguration(1, TimeUnit.MINUTES, 10).concurrencyLevel(1))));

            try {
                wrapper.remove("p");

                final Map<String, String> result = wrapper.getAll(new HashSet<>(Arrays.asList("p", "m")));

                assertTrue(result.containsKey("p"));
                assertNull(result.get("p"));
                assertEquals("loaded-m", result.get("m"));
                assertEquals(Arrays.asList("load m"), loader.sortedCalls()); // no loader call for "p", and no loadAll
            } finally {
                wrapper.close();
            }
        }
    }

    /**
     * Regression test for the bulk-operation null-element validation gap.
     *
     * <p>Before the fix, a non-null key set containing a {@code null} element passed the wrapper's
     * validation and surfaced as Ehcache's internal {@code NullPointerException} — an undocumented
     * exception type inconsistent with the wrapper's IllegalArgumentException-based validation
     * everywhere else. The fix validates elements up front.
     */
    @Test
    void getAllNullElementThrowsIllegalArgumentException() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            final Set<String> keys = new HashSet<>();
            keys.add("a");
            keys.add(null);
            assertThrows(IllegalArgumentException.class, () -> wrapper.getAll(keys));
        } finally {
            cm.close();
        }
    }

    @Test
    void getAllNullKeys() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.getAll(null));
        } finally {
            cm.close();
        }
    }

    @Test
    void getAllUnbatchedWriteBehindLoaderReceivesIndividualLoads() throws Exception {
        final RecordingWriter loader = new RecordingWriter(1);

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("writeBehindReads",
                    heapConfig().withLoaderWriter(loader).withService(WriteBehindConfigurationBuilder.newUnBatchedWriteBehindConfiguration())));

            try {
                wrapper.put("a", "v-a");
                assertEquals(Arrays.asList("write a"), loader.awaitSortedCalls()); // the queued write has been delivered
                loader.calls.clear();

                assertEquals(expectedLoadedValues("a", "m1", "m2"), wrapper.getAll(new HashSet<>(Arrays.asList("a", "m1", "m2"))));
                assertEquals(Arrays.asList("load m1", "load m2"), loader.sortedCalls());
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void getAllWithoutWriteBehindLoaderReceivesOneLoadAllPerMissingKey() throws Exception {
        final RecordingWriter loader = new RecordingWriter(0);

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("readThroughAll", heapConfig().withLoaderWriter(loader)));

            try {
                wrapper.put("a", "v-a");
                loader.calls.clear(); // drop the write-through "write a"

                assertEquals(expectedLoadedValues("a", "m1", "m2"), wrapper.getAll(new HashSet<>(Arrays.asList("a", "m1", "m2"))));
                assertEquals(Arrays.asList("loadAll [m1]", "loadAll [m2]"), loader.sortedCalls());
            } finally {
                wrapper.close();
            }
        }
    }

    // Writes

    @Test
    void putAll() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            final Map<String, String> entries = new HashMap<>();
            entries.put("a", "1");
            entries.put("b", "2");
            wrapper.putAll(entries);
            assertEquals("1", wrapper.getOrNull("a"));
            assertEquals("2", wrapper.getOrNull("b"));
        } finally {
            cm.close();
        }
    }

    @Test
    void putAllNullEntries() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(null));
        } finally {
            cm.close();
        }
    }

    @Test
    void putAllReturnsNormallyAndDropsEveryRequestedKeyWhenOneValueCannotBeCopied() {
        final Copier<String> copier = new Copier<>() {
            @Override
            public String copyForRead(final String value) {
                return value;
            }

            @Override
            public String copyForWrite(final String value) {
                if ("uncopyable".equals(value)) {
                    throw new IllegalStateException("cannot copy");
                }
                return value;
            }
        };
        final CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("copied",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10)).withValueCopier(copier)));
            wrapper.putAll(Map.of("a", "old", "b", "old", "other", "old"));

            // The bulk path hides the failure behind the resilience strategy, unlike a single put.
            assertThrows(IllegalStateException.class, () -> wrapper.put("a", "uncopyable"));
            assertEquals("old", wrapper.getOrNull("a"));

            wrapper.putAll(Map.of("a", "new", "b", "uncopyable"));
            assertNull(wrapper.getOrNull("a"));
            assertNull(wrapper.getOrNull("b"));
            assertEquals("old", wrapper.getOrNull("other"));
        } finally {
            manager.close();
        }
    }

    @ParameterizedTest(name = "null key: {0}")
    @ValueSource(booleans = { false, true })
    void putAllRejectsInvalidEntriesBeforeWritingAnything(final boolean nullKey) {
        final CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(manager));
            final Map<String, String> entries = new LinkedHashMap<>();
            entries.put("valid", "value");
            entries.put(nullKey ? null : "invalid", nullKey ? "value" : null);

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(entries));
            assertEquals(nullKey ? "null key is found in entries" : "null value is found in entries", failure.getMessage());
            assertNull(wrapper.getOrNull("valid"), "validation must finish before the first write");
        } finally {
            manager.close();
        }
    }

    @Test
    void putIfAbsent() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertNull(wrapper.putIfAbsent("k", "v1"));
            assertEquals("v1", wrapper.putIfAbsent("k", "v2"));
            assertEquals("v1", wrapper.getOrNull("k"));
        } finally {
            cm.close();
        }
    }

    @Test
    void putIfAbsentCanReturnALoadedValueWithoutWritingTheCandidate() {
        final RecordingWriter loader = new RecordingWriter(0);
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("loadBeforePut", heapConfig().withLoaderWriter(loader)));
            try {
                assertFalse(wrapper.containsKey("k"));
                assertEquals("loaded-k", wrapper.putIfAbsent("k", "candidate"));
                assertEquals("loaded-k", wrapper.getOrNull("k"));
                assertEquals(List.of("load k"), loader.sortedCalls());
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void conditionalOperationsCanLoadMissingKeysBeforeComparingOrWriting() {
        final RecordingWriter loader = new RecordingWriter(0);
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> cache = new Ehcache<>(manager.createCache("conditional", heapConfig().withLoaderWriter(loader)));
            try {
                assertEquals("loaded-a", cache.replace("a", "replacement"));
                assertTrue(cache.replace("b", "loaded-b", "replacement"));
                assertTrue(cache.remove("c", "loaded-c"));
                assertFalse(cache.remove("d", "different"));
                assertEquals("replacement", cache.getOrNull("a"));
                assertEquals("replacement", cache.getOrNull("b"));
                assertFalse(cache.containsKey("c"));
                assertTrue(cache.containsKey("d"), "a mismatch can leave the loaded value in the cache");
                assertEquals(List.of("delete c", "load a", "load b", "load c", "load d", "write a", "write b"), loader.sortedCalls());
            } finally {
                cache.close();
            }
        }
    }

    @Test
    void putIfAbsentNullKey() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.putIfAbsent(null, "v"));
        } finally {
            cm.close();
        }
    }

    /** A zero creation expiry makes putIfAbsent report "no previous mapping" without retaining the value. */
    @Test
    void putIfAbsentZeroCreationExpiryReturnsNullWithoutStoring() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final org.ehcache.Cache<String, String> underlying = cm.createCache("zeroExpiry",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10))
                            .withExpiry(org.ehcache.config.builders.ExpiryPolicyBuilder.timeToLiveExpiration(java.time.Duration.ZERO)));
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            assertNull(wrapper.putIfAbsent("k", "v"));
            assertNull(wrapper.getOrNull("k"));
        } finally {
            cm.close();
        }
    }

    @Test
    void putNullKey() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.put(null, "v", 0, 0));
        } finally {
            cm.close();
        }
    }

    /**
     * Null values are now rejected up-front with {@link IllegalArgumentException} (consistent with the
     * null-key contract), rather than surfacing as an unrelated {@code NullPointerException} from the
     * underlying Ehcache. Applies to both {@code put} and {@code putIfAbsent}.
     */
    @Test
    void putNullValue() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.put("k", null, 0, 0));
            assertThrows(IllegalArgumentException.class, () -> wrapper.putIfAbsent("k", null));
        } finally {
            cm.close();
        }
    }

    // Removals

    /**
     * Confirms clear() still works (it must clear), distinguishing intended clear() from close().
     */
    @Test
    void clearStillClears() {
        final CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final org.ehcache.Cache<String, String> underlying = newUnderlyingCache(cacheManager);

            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            wrapper.put("x", "y", 0, 0);
            assertEquals("y", underlying.get("x"));

            wrapper.clear();

            assertFalse(wrapper.isClosed());
            assertEquals(null, underlying.get("x"));
        } finally {
            cacheManager.close();
        }
    }

    @Test
    void removeAll() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("a", "1", 0, 0);
            wrapper.put("b", "2", 0, 0);
            final Set<String> keys = new HashSet<>();
            keys.add("a");
            keys.add("b");
            wrapper.removeAll(keys);
            assertNull(wrapper.getOrNull("a"));
            assertNull(wrapper.getOrNull("b"));
        } finally {
            cm.close();
        }
    }

    @Test
    void removeAllNullElementThrowsIllegalArgumentException() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("a", "1", 0, 0);
            final Set<String> keys = new HashSet<>();
            keys.add("a");
            keys.add(null);
            assertThrows(IllegalArgumentException.class, () -> wrapper.removeAll(keys));
            // Validation happens up front: nothing was removed.
            assertEquals("1", wrapper.getOrNull("a"));
        } finally {
            cm.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void putAllSinglePassValidationRejectsNullKeyOrValueWithoutCallingDelegateAndForwardsEmpty() {
        final org.ehcache.Cache<String, String> delegate = org.mockito.Mockito.mock(org.ehcache.Cache.class);
        final Ehcache<String, String> wrapper = new Ehcache<>(delegate);

        final Map<String, String> nullKeyMap = new java.util.LinkedHashMap<>();
        nullKeyMap.put("a", "1");
        nullKeyMap.put(null, "2");
        final IllegalArgumentException nullKeyError = assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(nullKeyMap));
        assertTrue(nullKeyError.getMessage().contains("null key"));

        final Map<String, String> nullValueMap = new java.util.LinkedHashMap<>();
        nullValueMap.put("a", "1");
        nullValueMap.put("b", null);
        final IllegalArgumentException nullValueError = assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(nullValueMap));
        assertTrue(nullValueError.getMessage().contains("null value"));

        org.mockito.Mockito.verify(delegate, org.mockito.Mockito.never()).putAll(ArgumentMatchers.any());

        wrapper.putAll(Map.of());
        org.mockito.Mockito.verify(delegate).putAll(Map.of());
    }

    @Test
    void removeAllNullKeys() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.removeAll(null));
        } finally {
            cm.close();
        }
    }

    /** Pins the class-level warning: a store failure makes the default resilience strategy call the writer's delete. */
    @Test
    void storeFailureCleanupDeletesTheKeyThroughTheWriter() {
        final String tooLarge = "x".repeat(3 * 1024 * 1024); // the whole off-heap tier holds 1 MB
        final RecordingWriter writer = new RecordingWriter(0) {
            @Override
            public String load(final String key) {
                super.load(key);
                return tooLarge;
            }
        };
        final CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("small",
                    CacheConfigurationBuilder
                            .newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.newResourcePoolsBuilder().offheap(1, MemoryUnit.MB))
                            .withLoaderWriter(writer)));

            assertEquals(tooLarge, wrapper.getOrNull("read"));
            assertEquals("delete read", writer.calls.getLast());

            assertTrue(wrapper.put("written", tooLarge));
            assertEquals("delete written", writer.calls.getLast());
        } finally {
            manager.close();
        }
    }

    @Test
    void repeatedRemovalOfAbsentKeysStillCallsTheWriter() {
        final RecordingWriter writer = new RecordingWriter(2);
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("missing", heapConfig().withLoaderWriter(writer)));
            try {
                wrapper.remove("absent");
                wrapper.remove("absent");
                assertFalse(wrapper.containsKey("absent"));
                assertEquals(List.of("delete absent", "delete absent"), writer.sortedCalls());
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingEntryWriterFailureReachesTheCallerAndAsyncFuture() throws Exception {
        final CacheLoaderWriter<String, String> writer = mock(CacheLoaderWriter.class);
        final Exception failure = new Exception("delete failed");
        org.mockito.Mockito.doThrow(failure).when(writer).delete("missing");
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("deleteFailure", heapConfig().withLoaderWriter(writer)));
            try {
                // Each removal reaches the write-through backend, even when no entry exists.
                assertSame(failure, assertThrows(CacheWritingException.class, () -> wrapper.remove("missing")).getCause());
                final var removal = wrapper.asyncRemove("missing");
                final ExecutionException asyncFailure = assertThrows(ExecutionException.class, () -> removal.get(5, TimeUnit.SECONDS));
                assertTrue(asyncFailure.getCause() instanceof CacheWritingException);
                assertSame(failure, asyncFailure.getCause().getCause());
                verify(writer, org.mockito.Mockito.times(2)).delete("missing");
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void removeDeletesEntry() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("k", "v", 0, 0);
            wrapper.remove("k");
            assertNull(wrapper.getOrNull("k"));
        } finally {
            cm.close();
        }
    }

    @Test
    void removeNullKey() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.remove(null));
        } finally {
            cm.close();
        }
    }

    // Membership and views

    @Test
    void containsKeyNullKey() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(IllegalArgumentException.class, () -> wrapper.containsKey(null));
        } finally {
            cm.close();
        }
    }

    @Test
    void containsKeyReportsPresence() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.put("k", "v", 0, 0);
            assertTrue(wrapper.containsKey("k"));
            assertFalse(wrapper.containsKey("missing"));
        } finally {
            cm.close();
        }
    }

    /**
     * Pins the documented containsKey semantics: the probe is not a time-to-idle access (so an idle
     * entry still expires), whereas getOrNull is one.
     */
    @Test
    void containsKeyDoesNotExtendTimeToIdleButGetOrNullDoes() {
        final AtomicLong millis = new AtomicLong(1_000_000L);

        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().using(new TimeSourceConfiguration(millis::get)).build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(
                    manager.createCache("tti", heapConfig().withExpiry(ExpiryPolicyBuilder.timeToIdleExpiration(Duration.ofSeconds(10)))));

            try {
                wrapper.put("probed", "v", 0, 0);
                wrapper.put("read", "v", 0, 0);

                millis.addAndGet(6_000L);
                assertTrue(wrapper.containsKey("probed"));
                assertEquals("v", wrapper.getOrNull("read"));

                // 12s after the writes: only the entry read through getOrNull had its 10s idle deadline extended.
                millis.addAndGet(6_000L);
                assertFalse(wrapper.containsKey("probed"), "containsKey must not count as a time-to-idle access");
                assertTrue(wrapper.containsKey("read"), "getOrNull counts as an access and extends time-to-idle");
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void keySetUnsupported() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(UnsupportedOperationException.class, wrapper::keySet);
        } finally {
            cm.close();
        }
    }

    @Test
    void sizeUnsupported() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            assertThrows(UnsupportedOperationException.class, wrapper::size);
        } finally {
            cm.close();
        }
    }

    // Lifecycle

    /**
     * Sanity check: a second close() is idempotent and still does not clear the underlying cache.
     */
    @Test
    void closeIsIdempotentAndNonDestructive() throws Exception {
        final CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final org.ehcache.Cache<String, String> underlying = newUnderlyingCache(cacheManager);

            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            final java.util.concurrent.ConcurrentHashMap<String, String> chm = new java.util.concurrent.ConcurrentHashMap<>();
            chm.put("a", "1");
            chm.put("b", "2");
            wrapper.putAll(chm);

            final java.lang.reflect.Field implField = Ehcache.class.getDeclaredField("cacheImpl");
            implField.setAccessible(true);
            org.junit.jupiter.api.Assertions.assertNotNull(implField.get(wrapper));

            wrapper.close();
            wrapper.close(); // idempotent, no exception

            assertNull(implField.get(wrapper), "close() must release the underlying Ehcache reference for GC");
            assertTrue(wrapper.isClosed());
            assertEquals("1", underlying.get("a"));
            assertEquals("2", underlying.get("b"));
        } finally {
            cacheManager.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void ownedDelegateCleanupFailureKeepsTheCallersPendingInterrupt() {
        final org.ehcache.UserManagedCache<String, String> delegate = mock(org.ehcache.UserManagedCache.class);
        final Ehcache<String, String> cache = new Ehcache<>(delegate, true);
        final IllegalStateException failure = new IllegalStateException("failed to close");
        org.mockito.Mockito.doAnswer(call -> {
            Thread.interrupted();
            throw failure;
        }).when(delegate).close();

        Thread.currentThread().interrupt();
        try {
            assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertTrue(cache.isClosed());
        cache.close();
        verify(delegate).close();
    }

    @Test
    void operationsAfterCloseThrow() {
        final CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true);
        try {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            wrapper.close();
            assertThrows(IllegalStateException.class, () -> wrapper.getOrNull("k"));
            assertThrows(IllegalStateException.class, () -> wrapper.put("k", "v", 0, 0));
            assertThrows(IllegalStateException.class, () -> wrapper.remove("k"));
            assertThrows(IllegalStateException.class, () -> wrapper.containsKey("k"));
            assertThrows(IllegalStateException.class, wrapper::clear);
            assertThrows(IllegalStateException.class, () -> wrapper.putIfAbsent("k", "v"));
            assertThrows(IllegalStateException.class, () -> wrapper.getAll(new HashSet<>()));
            assertThrows(IllegalStateException.class, () -> wrapper.putAll(new HashMap<>()));
            assertThrows(IllegalStateException.class, () -> wrapper.removeAll(new HashSet<>()));
        } finally {
            cm.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void readDetectsCloseBetweenTheInitialCheckAndTakingTheDelegateSnapshot() {
        final org.ehcache.Cache<String, String> delegate = mock(org.ehcache.Cache.class);
        final Ehcache<String, String> wrapper = new Ehcache<>(delegate) {
            @Override
            protected void assertNotClosed() {
                super.assertNotClosed();
                close();
            }
        };

        assertThrows(IllegalStateException.class, () -> wrapper.getOrNull("key"));
        assertTrue(wrapper.isClosed());
        assertThrows(IllegalStateException.class, () -> wrapper.put("key", "later"));
        assertThrows(IllegalStateException.class, () -> wrapper.setProperty("region", "east"));
        org.mockito.Mockito.verifyNoInteractions(delegate);
    }

    /** keySet and size are unsupported regardless of state, so closing does not turn them into IllegalStateException. */
    @Test
    void keySetAndSizeStayUnsupportedAfterClose() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(manager));
            wrapper.close();

            assertThrows(UnsupportedOperationException.class, wrapper::keySet);
            assertThrows(UnsupportedOperationException.class, wrapper::size);
        }
    }

    /**
     * isClosed reports only the wrapper's own state: once the CacheManager retires the delegate, the
     * wrapper still reports open while its operations fail with Ehcache's IllegalStateException.
     */
    @Test
    void delegateRemovedFromItsManagerFailsWithIllegalStateWhileWrapperStaysOpen() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("retired", heapConfig()));
            manager.removeCache("retired");

            assertFalse(wrapper.isClosed());
            assertThrows(IllegalStateException.class, () -> wrapper.getOrNull("k"));
            assertThrows(IllegalStateException.class, () -> wrapper.put("k", "v", 0, 0));
            assertThrows(IllegalStateException.class, () -> wrapper.containsKey("k"));
            assertThrows(IllegalStateException.class, wrapper::clear);
        }
    }

    /** Pins the documented ClassCastException for a key or value that does not match the configured types. */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void mismatchedKeyOrValueTypeIsRejectedWithClassCastException() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache raw = new Ehcache(manager.createCache("typed", heapConfig()));

            assertThrows(ClassCastException.class, () -> raw.put(1, "v", 0, 0));
            assertThrows(ClassCastException.class, () -> raw.put("k", 1, 0, 0));
            assertThrows(ClassCastException.class, () -> raw.getOrNull(1));
            assertThrows(ClassCastException.class, () -> raw.containsKey(1));
            assertThrows(ClassCastException.class, () -> raw.remove(1));
            assertNull(raw.getOrNull("k"), "a rejected write stores nothing");
        }
    }

    private static org.ehcache.Cache<String, String> newUnderlyingCache(final CacheManager cacheManager) {
        return cacheManager.createCache("c" + System.nanoTime(),
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(100)));
    }

    /**
     * Records each loader/writer callback as one string, e.g. {@code "load m"} or {@code "writeAll [a, b, c]"}.
     * Loads resolve every key to {@code "loaded-" + key}.
     */
    private static class RecordingWriter implements CacheLoaderWriter<String, String> {
        final List<String> calls = new CopyOnWriteArrayList<>();
        private final CountDownLatch expectedCalls;

        RecordingWriter(final int expectedCallCount) {
            expectedCalls = new CountDownLatch(expectedCallCount);
        }

        private void record(final String call) {
            calls.add(call);
            expectedCalls.countDown();
        }

        @Override
        public String load(final String key) {
            record("load " + key);
            return "loaded-" + key;
        }

        @Override
        public Map<String, String> loadAll(final Iterable<? extends String> keys) {
            final List<String> sortedKeys = new ArrayList<>();
            keys.forEach(sortedKeys::add);
            Collections.sort(sortedKeys);
            record("loadAll " + sortedKeys);

            final Map<String, String> loaded = new HashMap<>();
            sortedKeys.forEach(k -> loaded.put(k, "loaded-" + k));
            return loaded;
        }

        @Override
        public void write(final String key, final String value) {
            record("write " + key);
        }

        @Override
        public void writeAll(final Iterable<? extends Map.Entry<? extends String, ? extends String>> entries) {
            final List<String> keys = new ArrayList<>();
            entries.forEach(e -> keys.add(e.getKey()));
            Collections.sort(keys);
            record("writeAll " + keys);
        }

        @Override
        public void delete(final String key) {
            record("delete " + key);
        }

        @Override
        public void deleteAll(final Iterable<? extends String> keys) {
            final List<String> sortedKeys = new ArrayList<>();
            keys.forEach(sortedKeys::add);
            Collections.sort(sortedKeys);
            record("deleteAll " + sortedKeys);
        }

        /** Waits for the expected callbacks (write-behind delivers them on Ehcache's own threads) and returns them sorted. */
        List<String> awaitSortedCalls() throws InterruptedException {
            assertTrue(expectedCalls.await(10, TimeUnit.SECONDS), () -> "writer callbacks so far: " + calls);
            return sortedCalls();
        }

        /** Returns the callbacks recorded so far, sorted. Loads run synchronously on the caller's thread. */
        List<String> sortedCalls() {
            final List<String> sorted = new ArrayList<>(calls);
            Collections.sort(sorted);
            return sorted;
        }
    }

    private static Map<String, String> entriesOf(final String... keys) {
        final Map<String, String> entries = new HashMap<>();

        for (final String key : keys) {
            entries.put(key, "v-" + key);
        }

        return entries;
    }

    private static List<String> runBulkWritesThroughWriter(final RecordingWriter writer, final CacheConfigurationBuilder<String, String> config)
            throws InterruptedException {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("writer" + System.nanoTime(), config.withLoaderWriter(writer)));

            try {
                wrapper.putAll(entriesOf("a", "b", "c"));
                wrapper.removeAll(new HashSet<>(Arrays.asList("x", "y", "z"))); // absent keys still reach the writer

                return writer.awaitSortedCalls();
            } finally {
                wrapper.close();
            }
        }
    }

    private static CacheConfigurationBuilder<String, String> heapConfig() {
        return CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(100));
    }

    private static Map<String, String> expectedLoadedValues(final String presentKey, final String... missingKeys) {
        final Map<String, String> expected = new HashMap<>();
        expected.put(presentKey, "v-" + presentKey);

        for (final String key : missingKeys) {
            expected.put(key, "loaded-" + key);
        }

        return expected;
    }

    @Test
    void conditionalReplaceAndRemoveAndFastPathPutAllAndUserManagedOwnership() {
        final org.ehcache.UserManagedCache<String, String> managed = org.ehcache.config.builders.UserManagedCacheBuilder
                .newUserManagedCacheBuilder(String.class, String.class)
                .build(true);
        final Ehcache<String, String> cache = new Ehcache<>(managed, true);
        try {
            assertEquals(0L, cache.defaultLiveTime);
            assertEquals(0L, cache.defaultMaxIdleTime);

            assertNull(cache.replace("a", "1"));
            cache.put("a", "1");
            assertEquals("1", cache.replace("a", "2"));
            assertFalse(cache.replace("a", "wrong", "3"));
            assertTrue(cache.replace("a", "2", "3"));
            assertFalse(cache.remove("a", "wrong"));
            assertTrue(cache.remove("a", "3"));
            assertNull(cache.getOrNull("a"));

            // Null-forbidding maps (ConcurrentHashMap, Map.of) bypass the redundant O(N) null scan.
            final Map<String, String> chm = new java.util.concurrent.ConcurrentHashMap<>();
            chm.put("k1", "v1");
            chm.put("k2", "v2");
            cache.putAll(chm);
            cache.putAll(Map.of("k3", "v3"));
            cache.putAll(Map.of());
            assertEquals("v1", cache.getOrNull("k1"));
            assertEquals("v3", cache.getOrNull("k3"));

            assertThrows(IllegalArgumentException.class, () -> cache.remove(null, "1"));
            assertThrows(IllegalArgumentException.class, () -> cache.remove("a", null));
            assertThrows(IllegalArgumentException.class, () -> cache.replace(null, "1"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", null));
            assertThrows(IllegalArgumentException.class, () -> cache.replace(null, "1", "2"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", null, "2"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", "1", null));
        } finally {
            cache.close();
        }
        assertEquals(org.ehcache.Status.UNINITIALIZED, managed.getStatus(), "closeOnClose=true must close the UserManagedCache");
        cache.close();
        assertTrue(cache.isClosed());
    }
}
