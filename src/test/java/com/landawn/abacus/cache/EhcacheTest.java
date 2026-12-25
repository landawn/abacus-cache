/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.CacheAdapterFixtures.newUnderlyingCache;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.ehcache.CacheManager;
import org.ehcache.Status;
import org.ehcache.UserManagedCache;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ExpiryPolicyBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.builders.UserManagedCacheBuilder;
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
import org.mockito.Mockito;

class EhcacheTest {

    // Construction

    @Test
    void constructorRejectsANullDelegate() {
        assertThrows(IllegalArgumentException.class, () -> new Ehcache<String, String>(null));
    }

    @Test
    void constructorsDisablePerEntryDefaultExpirationLimits() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> managed = new Ehcache<>(newUnderlyingCache(manager));
            try {
                assertEquals(0L, managed.defaultLiveTime);
                assertEquals(0L, managed.defaultMaxIdleTime);
            } finally {
                managed.close();
            }
        }

        final UserManagedCache<String, String> standalone = UserManagedCacheBuilder.newUserManagedCacheBuilder(String.class, String.class).build(true);
        final Ehcache<String, String> owned = new Ehcache<>(standalone, true);
        try {
            assertEquals(0L, owned.defaultLiveTime);
            assertEquals(0L, owned.defaultMaxIdleTime);
        } finally {
            owned.close();
        }
    }

    // getOrNull and read-through loading

    @Test
    void getOrNullReturnsTheStoredValueOrNullOnAMiss() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                wrapper.put("k", "v", 0, 0);
                assertEquals("v", wrapper.getOrNull("k"));
                assertNull(wrapper.getOrNull("missing"));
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
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("small",
                    CacheConfigurationBuilder
                            .newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.newResourcePoolsBuilder().offheap(1, MemoryUnit.MB))
                            .withLoaderWriter(writer)));
            try {
                assertEquals(tooLarge, wrapper.getOrNull("read"));
                assertEquals("delete read", writer.calls.getLast());

                assertTrue(wrapper.put("written", tooLarge));
                assertEquals("delete written", writer.calls.getLast());
            } finally {
                wrapper.close();
            }
        }
    }

    // put and runtime type checks

    /** Pins the documented ClassCastException for a key or value that does not match the configured types. */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void mismatchedKeyOrValueTypeIsRejectedWithClassCastException() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache raw = new Ehcache(manager.createCache("typed", heapConfig()));
            try {
                assertThrows(ClassCastException.class, () -> raw.put(1, "v", 0, 0));
                assertThrows(ClassCastException.class, () -> raw.put("k", 1, 0, 0));
                assertThrows(ClassCastException.class, () -> raw.getOrNull(1));
                assertThrows(ClassCastException.class, () -> raw.containsKey(1));
                assertThrows(ClassCastException.class, () -> raw.remove(1));
                assertNull(raw.getOrNull("k"), "a rejected write stores nothing");
            } finally {
                raw.close();
            }
        }
    }

    // remove and writer failures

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
        Mockito.doThrow(failure).when(writer).delete("missing");
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("deleteFailure", heapConfig().withLoaderWriter(writer)));
            try {
                // Each removal reaches the write-through backend, even when no entry exists.
                assertSame(failure, assertThrows(CacheWritingException.class, () -> wrapper.remove("missing")).getCause());
                final var removal = wrapper.asyncRemove("missing");
                final ExecutionException asyncFailure = assertThrows(ExecutionException.class, () -> removal.get(5, TimeUnit.SECONDS));
                assertTrue(asyncFailure.getCause() instanceof CacheWritingException);
                assertSame(failure, asyncFailure.getCause().getCause());
                verify(writer, Mockito.times(2)).delete("missing");
            } finally {
                wrapper.close();
            }
        }
    }

    // containsKey and idle time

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

    // putIfAbsent

    @Test
    void putIfAbsentReturnsAndRetainsTheFirstValue() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertNull(wrapper.putIfAbsent("k", "v1"));
                assertEquals("v1", wrapper.putIfAbsent("k", "v2"));
                assertEquals("v1", wrapper.getOrNull("k"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void putIfAbsentRejectsANullKey() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertThrows(IllegalArgumentException.class, () -> wrapper.putIfAbsent(null, "v"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void putIfAbsentRejectsNullValue() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertThrows(IllegalArgumentException.class, () -> wrapper.putIfAbsent("k", null));
            } finally {
                wrapper.close();
            }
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

    /** A zero creation expiry makes putIfAbsent report "no previous mapping" without retaining the value. */
    @Test
    void putIfAbsentZeroCreationExpiryReturnsNullWithoutStoring() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final org.ehcache.Cache<String, String> underlying = cm.createCache("zeroExpiry",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10))
                            .withExpiry(ExpiryPolicyBuilder.timeToLiveExpiration(Duration.ZERO)));
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            try {
                assertNull(wrapper.putIfAbsent("k", "v"));
                assertNull(wrapper.getOrNull("k"));
            } finally {
                wrapper.close();
            }
        }
    }

    // Conditional removal and replacement

    @Test
    void conditionalRemoveAndReplaceUpdateMatchingValuesAndRejectNullArguments() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(manager));
            try {
                assertNull(wrapper.replace("a", "1"));
                wrapper.put("a", "1");
                assertEquals("1", wrapper.replace("a", "2"));
                assertFalse(wrapper.replace("a", "wrong", "3"));
                assertTrue(wrapper.replace("a", "2", "3"));
                assertFalse(wrapper.remove("a", "wrong"));
                assertTrue(wrapper.remove("a", "3"));
                assertNull(wrapper.getOrNull("a"));

                assertThrows(IllegalArgumentException.class, () -> wrapper.remove(null, "1"));
                assertThrows(IllegalArgumentException.class, () -> wrapper.remove("a", null));
                assertThrows(IllegalArgumentException.class, () -> wrapper.replace(null, "1"));
                assertThrows(IllegalArgumentException.class, () -> wrapper.replace("a", null));
                assertThrows(IllegalArgumentException.class, () -> wrapper.replace(null, "1", "2"));
                assertThrows(IllegalArgumentException.class, () -> wrapper.replace("a", null, "2"));
                assertThrows(IllegalArgumentException.class, () -> wrapper.replace("a", "1", null));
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

    // getAll

    @Test
    void getAllReturnsBothStoredValues() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                wrapper.put("a", "1", 0, 0);
                wrapper.put("b", "2", 0, 0);

                final Set<String> keys = new HashSet<>();
                keys.add("a");
                keys.add("b");
                final Map<String, String> got = wrapper.getAll(keys);
                assertEquals("1", got.get("a"));
                assertEquals("2", got.get("b"));
            } finally {
                wrapper.close();
            }
        }
    }

    /**
     * The heavily documented null-inclusion shape: an absent key appears in the result mapped to
     * {@code null} (so {@code containsKey} on the result is true) rather than being omitted.
     */
    @Test
    void getAllAbsentKeyMappedToNull() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                wrapper.put("present", "1", 0, 0);

                final Set<String> keys = new HashSet<>();
                keys.add("present");
                keys.add("missing");
                final Map<String, String> got = wrapper.getAll(keys);

                assertEquals("1", got.get("present"));
                assertTrue(got.containsKey("missing"), "an absent key must appear in the result");
                assertNull(got.get("missing"), "an absent key must be mapped to null");
            } finally {
                wrapper.close();
            }
        }
    }

    /** Pins the documented read-only caveat: Ehcache answers an empty key set with an immutable empty map. */
    @Test
    void getAllEmptyKeysReturnsImmutableEmptyMap() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                final Map<String, String> got = wrapper.getAll(Collections.emptySet());

                assertTrue(got.isEmpty());
                assertThrows(UnsupportedOperationException.class, () -> got.put("k", "v"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void getAllRejectsANullKeySet() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertThrows(IllegalArgumentException.class, () -> wrapper.getAll(null));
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
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                final Set<String> keys = new HashSet<>();
                keys.add("a");
                keys.add(null);
                assertThrows(IllegalArgumentException.class, () -> wrapper.getAll(keys));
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

    // putAll

    @Test
    void putAllStoresBothMappings() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                final Map<String, String> entries = new HashMap<>();
                entries.put("a", "1");
                entries.put("b", "2");
                wrapper.putAll(entries);
                assertEquals("1", wrapper.getOrNull("a"));
                assertEquals("2", wrapper.getOrNull("b"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void putAllAcceptsNullForbiddingAndEmptyMaps() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                // Null-forbidding maps (ConcurrentHashMap, Map.of) bypass the redundant O(N) null scan.
                final Map<String, String> chm = new ConcurrentHashMap<>();
                chm.put("k1", "v1");
                chm.put("k2", "v2");
                wrapper.putAll(chm);
                wrapper.putAll(Map.of("k3", "v3"));
                wrapper.putAll(Map.of());
                assertEquals("v1", wrapper.getOrNull("k1"));
                assertEquals("v2", wrapper.getOrNull("k2"));
                assertEquals("v3", wrapper.getOrNull("k3"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void putAllRejectsANullMap() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(null));
            } finally {
                wrapper.close();
            }
        }
    }

    @ParameterizedTest(name = "null key: {0}")
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void putAllRejectsInvalidEntriesBeforeDelegatingAndForwardsEmpty(final boolean nullKey) {
        final org.ehcache.Cache<String, String> delegate = mock(org.ehcache.Cache.class);
        final Ehcache<String, String> wrapper = new Ehcache<>(delegate);
        try {
            final Map<String, String> entries = new LinkedHashMap<>();
            entries.put("valid", "value");
            entries.put(nullKey ? null : "invalid", nullKey ? "value" : null);

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> wrapper.putAll(entries));
            assertEquals(nullKey ? "null key is found in entries" : "null value is found in entries", failure.getMessage());
            verify(delegate, never()).putAll(ArgumentMatchers.any());
            Mockito.verifyNoInteractions(delegate);

            wrapper.putAll(Map.of());
            verify(delegate).putAll(Map.of());
        } finally {
            wrapper.close();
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
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(manager.createCache("copied",
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(10)).withValueCopier(copier)));
            try {
                wrapper.putAll(Map.of("a", "old", "b", "old", "other", "old"));

                // The bulk path hides the failure behind the resilience strategy, unlike a single put.
                assertThrows(IllegalStateException.class, () -> wrapper.put("a", "uncopyable"));
                assertEquals("old", wrapper.getOrNull("a"));

                wrapper.putAll(Map.of("a", "new", "b", "uncopyable"));
                assertNull(wrapper.getOrNull("a"));
                assertNull(wrapper.getOrNull("b"));
                assertEquals("old", wrapper.getOrNull("other"));
            } finally {
                wrapper.close();
            }
        }
    }

    // removeAll

    @Test
    void removeAllDeletesEveryRequestedEntry() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                wrapper.put("a", "1", 0, 0);
                wrapper.put("b", "2", 0, 0);
                final Set<String> keys = new HashSet<>();
                keys.add("a");
                keys.add("b");
                wrapper.removeAll(keys);
                assertNull(wrapper.getOrNull("a"));
                assertNull(wrapper.getOrNull("b"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void removeAllRejectsANullKeySet() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                assertThrows(IllegalArgumentException.class, () -> wrapper.removeAll(null));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void removeAllNullElementThrowsIllegalArgumentException() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(cm));
            try {
                wrapper.put("a", "1", 0, 0);
                final Set<String> keys = new HashSet<>();
                keys.add("a");
                keys.add(null);
                assertThrows(IllegalArgumentException.class, () -> wrapper.removeAll(keys));
                // Validation happens up front: nothing was removed.
                assertEquals("1", wrapper.getOrNull("a"));
            } finally {
                wrapper.close();
            }
        }
    }

    // Bulk writes and deletes with a writer

    @Test
    void bulkOpsWriteThroughWriterReceivesOneBulkCallPerKey() throws Exception {
        final RecordingWriter writer = new RecordingWriter(6);

        assertEquals(Arrays.asList("deleteAll [x]", "deleteAll [y]", "deleteAll [z]", "writeAll [a]", "writeAll [b]", "writeAll [c]"),
                runBulkWritesThroughWriter(writer, heapConfig()));
    }

    @Test
    void bulkOpsUnbatchedWriteBehindWriterReceivesIndividualWritesAndDeletes() throws Exception {
        final RecordingWriter writer = new RecordingWriter(6);

        assertEquals(Arrays.asList("delete x", "delete y", "delete z", "write a", "write b", "write c"),
                runBulkWritesThroughWriter(writer, heapConfig().withService(WriteBehindConfigurationBuilder.newUnBatchedWriteBehindConfiguration())));
    }

    @Test
    void bulkOpsBatchedWriteBehindWriterReceivesMultiKeyBatches() throws Exception {
        // One stripe and a batch size equal to each call's key count: each batch is submitted as soon as it
        // fills (the one-minute max delay never elapses), so every call's keys arrive in a single callback.
        final RecordingWriter writer = new RecordingWriter(2);

        assertEquals(Arrays.asList("deleteAll [x, y, z]", "writeAll [a, b, c]"), runBulkWritesThroughWriter(writer,
                heapConfig().withService(WriteBehindConfigurationBuilder.newBatchedWriteBehindConfiguration(1, TimeUnit.MINUTES, 3).concurrencyLevel(1))));
    }

    // keySet and size

    /** keySet and size are unsupported regardless of state, so closing does not turn them into IllegalStateException. */
    @Test
    void keySetAndSizeAreUnsupportedBeforeAndAfterClose() {
        try (CacheManager manager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final Ehcache<String, String> wrapper = new Ehcache<>(newUnderlyingCache(manager));
            try {
                assertThrows(UnsupportedOperationException.class, wrapper::keySet);
                assertThrows(UnsupportedOperationException.class, wrapper::size);
            } finally {
                wrapper.close();
            }

            assertThrows(UnsupportedOperationException.class, wrapper::keySet);
            assertThrows(UnsupportedOperationException.class, wrapper::size);
        }
    }

    // clear

    /**
     * Confirms clear() still works (it must clear), distinguishing intended clear() from close().
     */
    @Test
    void clearRemovesDelegateEntriesAndKeepsTheWrapperOpen() {
        try (CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final org.ehcache.Cache<String, String> underlying = newUnderlyingCache(cacheManager);
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            try {
                wrapper.put("x", "y", 0, 0);
                assertEquals("y", underlying.get("x"));

                wrapper.clear();

                assertFalse(wrapper.isClosed());
                assertNull(underlying.get("x"));
            } finally {
                wrapper.close();
            }
        }
    }

    // close and isClosed

    /**
     * Sanity check: a second close() is idempotent and still does not clear the underlying cache.
     */
    @Test
    void closeIsIdempotentAndNonDestructive() throws Exception {
        try (CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
            final org.ehcache.Cache<String, String> underlying = newUnderlyingCache(cacheManager);
            final Ehcache<String, String> wrapper = new Ehcache<>(underlying);
            try {
                final ConcurrentHashMap<String, String> chm = new ConcurrentHashMap<>();
                chm.put("a", "1");
                chm.put("b", "2");
                wrapper.putAll(chm);

                final Field implField = Ehcache.class.getDeclaredField("cacheImpl");
                implField.setAccessible(true);
                assertNotNull(implField.get(wrapper));

                wrapper.close();
                wrapper.close(); // idempotent, no exception

                assertNull(implField.get(wrapper), "close() must release the underlying Ehcache reference for GC");
                assertTrue(wrapper.isClosed());
                assertEquals("1", underlying.get("a"));
                assertEquals("2", underlying.get("b"));
            } finally {
                wrapper.close();
            }
        }
    }

    @Test
    void ownedUserManagedCacheIsClosedWhenWrapperCloses() {
        final UserManagedCache<String, String> managed = UserManagedCacheBuilder.newUserManagedCacheBuilder(String.class, String.class).build(true);
        final Ehcache<String, String> cache = new Ehcache<>(managed, true);
        try {
            cache.put("k", "v");
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
        assertEquals(Status.UNINITIALIZED, managed.getStatus(), "closeOnClose=true must close the UserManagedCache");
        cache.close();
        assertTrue(cache.isClosed());
    }

    @Test
    @SuppressWarnings("unchecked")
    void ownedDelegateCleanupFailureKeepsTheCallersPendingInterrupt() {
        final UserManagedCache<String, String> delegate = mock(UserManagedCache.class);
        final Ehcache<String, String> cache = new Ehcache<>(delegate, true);
        final IllegalStateException failure = new IllegalStateException("failed to close");
        Mockito.doAnswer(call -> {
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
    void closeRejectsSupportedEntryAndBulkOperations() {
        try (CacheManager cm = CacheManagerBuilder.newCacheManagerBuilder().build(true)) {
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
            try {
                manager.removeCache("retired");

                assertFalse(wrapper.isClosed());
                assertThrows(IllegalStateException.class, () -> wrapper.getOrNull("k"));
                assertThrows(IllegalStateException.class, () -> wrapper.put("k", "v", 0, 0));
                assertThrows(IllegalStateException.class, () -> wrapper.containsKey("k"));
                assertThrows(IllegalStateException.class, wrapper::clear);
            } finally {
                wrapper.close();
            }
        }
    }

    // Subclass state checks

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
        try {
            assertThrows(IllegalStateException.class, () -> wrapper.getOrNull("key"));
            assertTrue(wrapper.isClosed());
            assertThrows(IllegalStateException.class, () -> wrapper.put("key", "later"));
            assertThrows(IllegalStateException.class, () -> wrapper.setProperty("region", "east"));
            Mockito.verifyNoInteractions(delegate);
        } finally {
            wrapper.close();
        }
    }

    // Fixtures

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
}
