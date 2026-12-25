/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.type.Type;

/** Access to entry state, maintenance and allocator bookkeeping for off-heap tests. */
final class OffHeapTestSupport {

    private OffHeapTestSupport() {
    }

    @SuppressWarnings("unchecked")
    static <K, V> ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>> entriesOf(final AbstractOffHeapCache<K, V> cache) throws ReflectiveOperationException {
        final Field entriesField = AbstractOffHeapCache.class.getDeclaredField("entries");
        entriesField.setAccessible(true);
        return (ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>>) entriesField.get(cache);
    }

    /**
     * Rebuilds a disk-backed entry that a disk-only {@code storeSelector} produced as if default
     * routing had spilled it (same type, size, and ActivityPrint; {@code diskOnly == false}). A
     * selector-routed disk-only value is never promoted, so promotion tests put through a disk-only
     * selector (the simplest way to get a disk entry) and then call this. Call right after the put,
     * before arming any key/store failure, and before holding references to the old Entry.
     */
    static <K> void markSpilled(final AbstractOffHeapCache<K, ?> cache, final K key) {
        try {
            markSpilledEntry(entriesOf(cache), key);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static <K, V> void markSpilledEntry(final ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>> entries, final K key) {
        entries.computeIfPresent(key, (k, entry) -> {
            assertFalse(entry.isMemory(), "markSpilled expects a disk-backed entry");
            assertTrue(entry.diskOnly, "markSpilled expects an entry routed disk-only by the storeSelector");
            return new AbstractOffHeapCache.Entry<>(entry.type, entry.size, entry.activityPrint, AbstractOffHeapCache.Entry.NO_SLOT, null);
        });
        assertFalse(entries.get(key).diskOnly);
    }

    static ReentrantReadWriteLock lifecycleLockOf(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.class.getDeclaredField("lifecycleLock");
        field.setAccessible(true);
        return (ReentrantReadWriteLock) field.get(cache);
    }

    /**
     * Makes the calling thread's next cleanup warning fail to queue. Prefer this to mocking the
     * construction of a JDK map, which can also break the mocking framework's own use of that class.
     */
    @SuppressWarnings("unchecked")
    static void failNextWarningQueue(final AbstractOffHeapCache<?, ?> cache, final Error failure) throws ReflectiveOperationException {
        final Field warningsField = AbstractOffHeapCache.class.getDeclaredField("cleanupWarnings");
        final Field batchesField = AbstractOffHeapCache.class.getDeclaredField("pendingWarningBatches");
        warningsField.setAccessible(true);
        batchesField.setAccessible(true);
        // The operation detaches this batch when it ends, like one that deferWarning() created.
        ((ThreadLocal<Map<String, Object>>) warningsField.get(cache)).set(new LinkedHashMap<>() {
            @Override
            public Object computeIfAbsent(final String message, final Function<? super String, ?> factory) {
                throw failure;
            }
        });
        ((AtomicInteger) batchesField.get(cache)).incrementAndGet();
    }

    static AtomicBoolean vacatingGateOf(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field vacatingField = AbstractOffHeapCache.class.getDeclaredField("vacating");
        vacatingField.setAccessible(true);
        return (AtomicBoolean) vacatingField.get(cache);
    }

    static void runMaintenance(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Method maintenance = AbstractOffHeapCache.class.getDeclaredMethod("runMaintenance");
        maintenance.setAccessible(true);
        maintenance.invoke(cache);
    }

    static void assertDoesNotScheduleVacation(final AbstractOffHeapCache<?, ?> cache, final Executable operation) throws ReflectiveOperationException {
        final Field finishedField = AbstractOffHeapCache.class.getDeclaredField("lastVacateFinishedNanos");
        finishedField.setAccessible(true);
        final long previousFinish = finishedField.getLong(cache);
        final Field gateField = AbstractOffHeapCache.class.getDeclaredField("vacating");
        gateField.setAccessible(true);
        final AtomicBoolean gate = (AtomicBoolean) gateField.get(cache);

        assertDoesNotThrow(operation);

        // Submission raises the gate before enqueueing; completion publishes its timestamp before
        // clearing the gate. Read in this order to detect both queued and already-finished work.
        assertFalse(gate.get(), "the operation must not enqueue a vacation");
        assertEquals(previousFinish, finishedField.getLong(cache), "the operation must not complete a vacation");
    }

    static int totalOccupiedSlots(final OffHeapCacheStats stats) {
        int total = 0;
        for (final Map<Integer, Integer> perSegment : stats.occupiedSlots().values()) {
            for (final int cardinality : perSegment.values()) {
                total += cardinality;
            }
        }
        return total;
    }

    // ByteBufferType.byteArrayOf() reads bytes [0, position); build a buffer whose written content
    // (position advanced to the end) is exactly the supplied data so it round-trips through the cache.
    static ByteBuffer bufferOf(final byte[] data) {
        final ByteBuffer bb = ByteBuffer.allocate(data.length);
        bb.put(data);
        return bb;
    }

    static void setActivityTime(final ActivityPrint activity, final String fieldName, final long value) {
        try {
            final Field field = ActivityPrint.class.getDeclaredField(fieldName);
            field.setAccessible(true);
            field.setLong(activity, value);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /** Replaces an entry's final {@code activityPrint}, e.g. with a spy that pauses inside {@code isExpired()}. */
    static void setEntryActivityPrint(final AbstractOffHeapCache.Entry<?> entry, final ActivityPrint activityPrint) throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.Entry.class.getDeclaredField("activityPrint");
        field.setAccessible(true);
        field.set(entry, activityPrint);
    }

    static void assertReleasedConfiguration(final AbstractOffHeapCache<?, ?> cache) {
        assertNull(cache.serializer);
        assertNull(cache.deserializer);
        assertNull(cache.offHeapStore);
        assertNull(cache.storeSelector);
        assertNull(cache.testerForLoadingItemFromDiskToMemory);
    }

    static Method putToDiskMethod() throws ReflectiveOperationException {
        final Method method = AbstractOffHeapCache.class.getDeclaredMethod("putToDisk", Object.class, Type.class, byte[].class, long.class, long.class,
                boolean.class);
        method.setAccessible(true);
        return method;
    }

    /**
     * Stands in for the cache's {@code classesWithEmptySegments}: once armed, the next reclamation's
     * walk over the classes fails (once) with a simulated OutOfMemoryError. The allocator's own steps
     * allocate nothing, so this is the remaining way to make a reclamation fail.
     */
    static final class FailingReclamationBitSet extends java.util.BitSet {
        volatile boolean armed;

        FailingReclamationBitSet(final java.util.BitSet source) {
            super(Math.max(1, source.size()));
            or(source);
        }

        @Override
        public int nextSetBit(final int fromIndex) {
            if (armed) {
                armed = false;
                throw new OutOfMemoryError("forced reclamation failure");
            }

            return super.nextSetBit(fromIndex);
        }
    }

    /** Replaces the cache's final {@code classesWithEmptySegments} with a disarmed {@link FailingReclamationBitSet} copy. */
    static FailingReclamationBitSet installFailingReclamation(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
        field.setAccessible(true);
        final FailingReclamationBitSet failing = new FailingReclamationBitSet((java.util.BitSet) field.get(cache));
        field.set(cache, failing);
        return failing;
    }

    /** Throws {@code failure} unchanged; a checked one escapes without being declared. */
    @SuppressWarnings("unchecked")
    static <T extends Throwable> T sneakyThrow(final Throwable failure) throws T {
        throw (T) failure;
    }
}
