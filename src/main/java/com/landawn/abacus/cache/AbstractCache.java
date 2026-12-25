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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Properties;
import com.landawn.abacus.util.u.Optional;

/**
 * Base class for caches that implement synchronous data access. {@link #get(Object)} wraps
 * {@link #getOrNull(Object)} in an {@link Optional}, and {@link #put(Object, Object)} forwards
 * the configured default timings. Subclasses determine which expiration settings they support.
 *
 * <p>The asynchronous methods submit the corresponding synchronous operation to a shared,
 * bounded executor. Argument validation and the closed-state check run on a worker. A
 * rejected submission fails immediately, while a failed operation completes its future
 * exceptionally. An asynchronous continuation on the returned future makes a separate
 * submission and can be rejected even when the original task was accepted. Closing one
 * cache does not shut down the shared executor.
 *
 * <p>Subclasses must implement:
 * <ul>
 * <li>{@link #getOrNull(Object)} - direct value retrieval.</li>
 * <li>{@link #put(Object, Object, long, long)} - storage with expiration.</li>
 * <li>{@link #remove(Object)} - entry removal.</li>
 * <li>{@link #containsKey(Object)} - key existence check.</li>
 * <li>{@link #keySet()} - key enumeration (may throw {@link UnsupportedOperationException} if unsupported).</li>
 * <li>{@link #size()} - entry count (may be approximate or unsupported depending on the implementation).</li>
 * <li>{@link #clear()} - bulk removal.</li>
 * <li>{@link #close()} - explicit early retirement when the owning application requires it.</li>
 * <li>{@link #isClosed()} - state check.</li>
 * </ul>
 *
 * <p>Subclasses should coordinate shutdown with concurrent access, document resource
 * ownership, and keep {@link #close()} idempotent. The property map is independent of the
 * stored entries; property reads remain available after closure, while {@link #setProperty(String, Object)}
 * and {@link #removeProperty(String)} reject mutations once closed.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @see Cache
 * @see LocalCache
 * @see DistributedCache
 */
public abstract class AbstractCache<K, V> implements Cache<K, V> {

    // A class-local lookup keeps private field access with the declaring class. One
    // handle per field avoids a separate atomic wrapper or monitor per cache.
    static VarHandle fieldHandle(final MethodHandles.Lookup lookup, final String name, final Class<?> type) {
        try {
            return lookup.findVarHandle(lookup.lookupClass(), name, type);
        } catch (final ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final ThreadGroup CACHE_THREADS = createCacheThreadGroup();

    private static ThreadGroup createCacheThreadGroup() {
        // Even the thread that first loads this class may belong to a short-lived application.
        // A parent group's interrupt() reaches all descendants, so use a sibling of application groups.
        ThreadGroup root = Thread.currentThread().getThreadGroup();
        while (root.getParent() != null) {
            root = root.getParent();
        }
        return new ThreadGroup(root, "abacus-cache");
    }

    static Thread.Builder.OfPlatform cacheThread() {
        // Pools create workers lazily on arbitrary submitters, including after idle reclamation.
        return Thread.ofPlatform().group(CACHE_THREADS).priority(Thread.NORM_PRIORITY).inheritInheritableThreadLocals(false);
    }

    static void resetWorkerContext() {
        // A backend callback can change the worker even if it throws. Release its class loader
        // before the worker goes idle and restore the defaults for the next cache's task.
        final Thread worker = Thread.currentThread();
        final ClassLoader systemLoader = ClassLoader.getSystemClassLoader();
        if (worker.getContextClassLoader() != systemLoader) {
            worker.setContextClassLoader(systemLoader);
        }
        if (worker.getPriority() != Thread.NORM_PRIORITY) {
            worker.setPriority(Thread.NORM_PRIORITY);
        }
    }

    /**
     * Shared executor for asynchronous operations and off-heap pressure eviction.
     * Up to eight workers per processor (minimum 64, maximum 256) can run concurrently.
     * Once another 1,024 tasks are queued, submission throws {@link RejectedExecutionException}
     * immediately. This bounds the number of pending operations retaining keys, values and caches.
     * Applications should also limit outstanding work according to the size of their values.
     * Neither the workers nor the shutdown hook inherit the creating thread's
     * {@link InheritableThreadLocal} values. Workers run at normal priority in a dedicated
     * thread group so interrupting a submitter's application group does not interrupt shared work.
     * Workers start with the system class loader as their context class loader. The pool
     * restores that loader and normal priority after each task, including failed tasks.
     * Callbacks remain responsible for clearing any thread-local state they install. A serializer,
     * loader or client that finds classes through {@link Thread#getContextClassLoader()} must
     * be given the application's class loader explicitly to work in the asynchronous methods.
     * The pool grows with concurrent demand and reclaims idle workers after 180 seconds.
     * Worker threads are daemon threads and the pool is shut down
     * by a JVM exit hook, so an application that only used async cache operations can
     * still exit normally. That hook stops accepting new tasks and then waits up to 120 seconds
     * for queued and running ones to finish, so a backlog of slow backend calls can delay JVM
     * exit by up to that long.
     *
     * <p>All caches using this copy of {@code AbstractCache} share the executor. A separate
     * class loader that defines its own copy creates a separate pool. Subclasses may submit
     * work but must leave the executor running for the other caches.
     */
    protected static final AsyncExecutor asyncExecutor = createAsyncExecutor();

    /**
     * Creates the shared executor and registers its JVM shutdown hook when possible.
     *
     * <p>If the hook cannot be registered because JVM shutdown has begun, the executor still uses
     * daemon threads, just without the delayed-shutdown hook. That fallback only helps when
     * abacus-common is already initialized: loading this class for the first time from a shutdown
     * hook in a fresh JVM fails earlier, because abacus-common's own class initialization registers
     * shutdown hooks too and throws {@link ExceptionInInitializerError}. Nothing in this class can
     * intercept that.
     *
     * @return the executor used by asynchronous cache operations
     */
    static AsyncExecutor createAsyncExecutor() {
        final ThreadPoolExecutor pool = createAsyncPool(Math.clamp(IOUtil.CPU_CORES * 8, 64, 256));
        registerShutdownHook(pool, "abacus-cache-shutdown");
        return new AsyncExecutor(Executors.unconfigurableExecutorService(pool));
    }

    static ThreadPoolExecutor createAsyncPool(final int workers) {
        return new AsyncPool(workers, cacheThread().daemon().name("abacus-cache-", 0).factory());
    }

    // A fixed core starts a thread on every submission until the core is full, even for
    // serial calls. A permanently small core queues concurrent work behind blocked I/O.
    private static final class AsyncPool extends ThreadPoolExecutor {
        // Count submissions in progress as well as queued and running work. A sample of
        // getActiveCount() misses tasks between dequeue and execution and can stall growth.
        private final AtomicInteger outstanding = new AtomicInteger();
        // A worker may serve many tasks. Count once per thread lifetime so ordinary
        // submissions after a burst need no ThreadPoolExecutor.getPoolSize() lock.
        private final AtomicInteger liveWorkers = new AtomicInteger();
        private volatile boolean resetting;

        AsyncPool(final int workers, final ThreadFactory factory) {
            super(1, workers, 180L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1024), factory);
            setThreadFactory(worker -> factory.newThread(() -> {
                liveWorkers.incrementAndGet();
                try {
                    worker.run();
                } finally {
                    liveWorkers.decrementAndGet();
                    replaceRetiredWorker();
                }
            }));
            allowCoreThreadTimeOut(true);
        }

        @Override
        public void execute(final Runnable task) {
            if (task == null || isShutdown()) {
                // Preserve the executor's validation and rejection policy without resizing.
                super.execute(task);
                return;
            }

            final int demand = outstanding.incrementAndGet();
            try {
                adjustWorkers(demand);

                // Leave admission, shutdown and rejection to ThreadPoolExecutor. In particular,
                // eviction must never run inline while a submitter holds cache locks.
                super.execute(task);
            } catch (final Throwable failure) {
                outstanding.decrementAndGet();
                throw failure;
            }
            replaceRetiredWorker();
        }

        /**
         * Starts a worker for a task queued while an idle worker was retiring. A worker whose
         * keep-alive has expired leaves without checking the queue again, and ThreadPoolExecutor
         * replaces it only if it was the last one. The task would otherwise wait for a busy worker
         * or for the next submission. A submitter queues its task before reading liveWorkers, and
         * a retiring worker lowers liveWorkers before reading the queue, so one of them sees the other.
         */
        private void replaceRetiredWorker() {
            if (liveWorkers.get() >= Math.min(outstanding.get(), getCorePoolSize()) || getQueue().isEmpty()) {
                return;
            }

            // Several workers can retire together and see the same queued task. Count replacements
            // that have been started but have not entered run() yet, and reserve one at a time.
            synchronized (outstanding) {
                if (getPoolSize() < outstanding.get()) {
                    try {
                        prestartCoreThread();
                    } catch (final OutOfMemoryError e) {
                        // No native thread is available. The task was accepted and stays queued for a busy worker.
                    }
                }
            }
        }

        private void adjustWorkers(final int demand) {
            if (!resetting) {
                final int core = getCorePoolSize();
                final boolean grow = demand > core && core < getMaximumPoolSize();
                // A long-running request can outlive the other workers in a burst.
                // Waiting for demand to fall to one would recreate the old peak on serial calls.
                final boolean expired = demand < core && liveWorkers.get() < core;
                if (!grow && !expired) {
                    return;
                }
            }

            synchronized (outstanding) {
                // Earlier arrivals are already counted. Later ones observe resetting and
                // wait here, or observe the lower core and check their own demand.
                resetting = true;
                try {
                    if (demand < getCorePoolSize()) {
                        // A new worker may not have started running yet. Confirm the
                        // exact pool size before reducing the core.
                        final int needed = Math.max(getPoolSize(), outstanding.get());
                        if (needed < getCorePoolSize()) {
                            setCorePoolSize(needed);
                        }
                    }

                    // Recheck after the reset in case another submitter joined this burst.
                    final int target = Math.min(getMaximumPoolSize(), outstanding.get());
                    if (target > getCorePoolSize()) {
                        setCorePoolSize(target);
                    }
                } finally {
                    resetting = false;
                }
            }
        }

        @Override
        protected void afterExecute(final Runnable task, final Throwable failure) {
            outstanding.decrementAndGet();
            resetWorkerContext();
        }
    }

    /**
     * Requests an orderly shutdown of a shared daemon executor at JVM exit and waits up to
     * 120 seconds for its tasks. Registration is skipped if JVM shutdown has started.
     * Use this only for application-wide executors because the hook holds a strong reference
     * to the executor until exit.
     *
     * @param executor the executor to shut down
     * @param name the shutdown hook's nonblank thread name
     * @throws IllegalArgumentException if the executor is null or the name is null or blank
     */
    static void registerShutdownHook(final ExecutorService executor, final String name) {
        N.checkArgNotNull(executor, "executor");
        N.checkArgument(name != null && !name.isBlank(), "Shutdown hook name must not be blank");

        // A hook stays reachable until JVM exit. Using the default thread factory here would
        // pin the initializing request even though the pool's own workers are isolated.
        final Thread hook = cacheThread().name(name).unstarted(() -> {
            executor.shutdown();
            try {
                executor.awaitTermination(120, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            Runtime.getRuntime().addShutdownHook(hook);
        } catch (final IllegalStateException e) {
            // Shutdown has already started. The daemon workers cannot delay JVM exit.
        }
    }

    /**
     * Property bag for storing custom configuration and metadata.
     * Can be used by cache implementations and users to store arbitrary properties.
     * Backed by a synchronized map so property operations through this cache or the live view
     * returned by {@link #getProperties()} are serialized. The custom wrapper below also delegates
     * inherited {@link java.util.Map} default operations such as {@code computeIfAbsent}, {@code compute},
     * and {@code merge} directly to that synchronized map (alongside {@link Properties}'s own delegated
     * operations such as {@code putIfAbsent}). {@code forEach}, formatting, hashing, map equality,
     * and {@code containsValue} use shallow snapshots to keep value callbacks outside
     * the map lock. Conditional removals and replacements also compare values outside
     * the lock, then verify the mapping before changing it. Individual operations on the live
     * collection views are synchronized too,
     * but iterators, spliterators, and streams obtained from
     * those views are not safe while another thread mutates the properties because the backing
     * map's mutex is internal.
     * Use {@link Properties#copy()} to obtain a stable snapshot for traversal.
     */
    protected final Properties<String, Object> properties = new SynchronizedProperties<>();

    /**
     * A {@link Properties} implementation backed by one synchronized map. Traversals
     * implemented by {@code Properties} itself also need synchronization or a snapshot.
     */
    private static final class SynchronizedProperties<K, V> extends Properties<K, V> {

        private static final Object[] NO_ENTRIES = {};

        SynchronizedProperties() {
            values = Collections.synchronizedMap(values);
        }

        @Override
        public boolean remove(final Object key, final Object value) {
            return updateIfEqual(key, value, false, null);
        }

        @Override
        public boolean replace(final K key, final V oldValue, final V newValue) {
            return updateIfEqual(key, oldValue, true, newValue);
        }

        @SuppressWarnings("unchecked")
        private boolean updateIfEqual(final Object key, final Object expected, final boolean isReplace, final V newValue) {
            // Fast path for null expected value: a non-null stored value can never legally equal null,
            // so comparing under the lock avoids invoking a stored value's equals(null) and saves a lock round-trip.
            if (expected == null) {
                synchronized (values) {
                    if (values.get(key) != null || !values.containsKey(key)) {
                        return false;
                    }
                    if (isReplace) {
                        values.put((K) key, newValue);
                    } else {
                        values.remove(key);
                    }
                    return true;
                }
            }

            // The synchronized map's conditional methods call equals under its lock. A value
            // can itself be another cache's property bag, so comparing it there risks deadlock.
            for (;;) {
                final V observed = values.get(key);
                if (observed == null || !Objects.equals(observed, expected)) {
                    return false;
                }

                synchronized (values) {
                    // Another writer may have changed the mapping during the comparison.
                    // Retry on a different reference before committing.
                    if (values.get(key) != observed) {
                        continue;
                    }
                    if (isReplace) {
                        values.put((K) key, newValue);
                    } else {
                        values.remove(key);
                    }
                    return true;
                }
            }
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException if {@code action} is {@code null}
         * @throws RuntimeException if {@code action} throws while processing an entry
         */
        @SuppressWarnings("unchecked")
        @Override
        public void forEach(final BiConsumer<? super K, ? super V> action) throws IllegalArgumentException, RuntimeException {
            N.checkArgNotNull(action, cs.action);

            // A visitor may write into another property bag. Never hold both map locks.
            final Object[] entries = snapshotEntries();
            for (int i = 0; i < entries.length; i += 2) {
                action.accept((K) entries[i], (V) entries[i + 1]);
            }
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException if {@code function} is {@code null}
         * @throws RuntimeException if {@code function} throws while computing a replacement value
         * @throws ConcurrentModificationException if {@code function} structurally modifies this map during traversal
         */
        @Override
        public void replaceAll(final BiFunction<? super K, ? super V, ? extends V> function)
                throws IllegalArgumentException, RuntimeException, ConcurrentModificationException {
            N.checkArgNotNull(function, cs.function);

            values.replaceAll(function);
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException if {@code mappingFunction} is {@code null}
         * @throws RuntimeException if {@code mappingFunction} throws while computing a missing value
         * @throws ConcurrentModificationException if {@code mappingFunction} structurally modifies this map
         */
        @Override
        public V computeIfAbsent(final K key, final Function<? super K, ? extends V> mappingFunction)
                throws IllegalArgumentException, RuntimeException, ConcurrentModificationException {
            N.checkArgNotNull(mappingFunction, cs.mappingFunction);

            return values.computeIfAbsent(key, mappingFunction);
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException if {@code remappingFunction} is {@code null}
         * @throws RuntimeException if {@code remappingFunction} throws while updating a present non-null value
         * @throws ConcurrentModificationException if {@code remappingFunction} structurally modifies this map
         */
        @Override
        public V computeIfPresent(final K key, final BiFunction<? super K, ? super V, ? extends V> remappingFunction)
                throws IllegalArgumentException, RuntimeException, ConcurrentModificationException {
            N.checkArgNotNull(remappingFunction, cs.remappingFunction);

            return values.computeIfPresent(key, remappingFunction);
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException if {@code remappingFunction} is {@code null}
         * @throws RuntimeException if {@code remappingFunction} throws while computing the new mapping
         * @throws ConcurrentModificationException if {@code remappingFunction} structurally modifies this map
         */
        @Override
        public V compute(final K key, final BiFunction<? super K, ? super V, ? extends V> remappingFunction)
                throws IllegalArgumentException, RuntimeException, ConcurrentModificationException {
            N.checkArgNotNull(remappingFunction, cs.remappingFunction);

            return values.compute(key, remappingFunction);
        }

        /**
         * {@inheritDoc}
         *
         * @throws NullPointerException if {@code value} is {@code null}, as required by {@link java.util.Map#merge}
         * @throws IllegalArgumentException if {@code remappingFunction} is {@code null}
         * @throws RuntimeException if {@code remappingFunction} throws while combining a present non-null value with {@code value}
         * @throws ConcurrentModificationException if {@code remappingFunction} structurally modifies this map
         */
        @Override
        public V merge(final K key, final V value, final BiFunction<? super V, ? super V, ? extends V> remappingFunction)
                throws NullPointerException, IllegalArgumentException, RuntimeException, ConcurrentModificationException {
            // Preserve Map.merge's null-value exception while validating in parameter order.
            Objects.requireNonNull(value);
            N.checkArgNotNull(remappingFunction, cs.remappingFunction);

            return values.merge(key, value, remappingFunction);
        }

        @Override
        public void putAll(final Map<? extends K, ? extends V> m) {
            Objects.requireNonNull(m);
            if (m == this) {
                return;
            }
            if (m instanceof final SynchronizedProperties<? extends K, ? extends V> source) {
                // Snapshot before taking the destination lock. A flat array avoids building
                // a second hash table and one temporary map node per source property.
                putEntries(source.snapshotEntries());
                return;
            }
            final int size = m.size();
            if (size == 0) {
                return;
            }
            if (isImmutableJdkMap(m.getClass())) {
                // Map.of and Map.copyOf cannot change or acquire another map's monitor.
                values.putAll(m);
                return;
            }

            // A synchronized source can be hidden behind an unmodifiable view. Call its
            // forEach outside our monitor so it can lock its own traversal without nesting locks.
            final Map<K, V> snapshot = LinkedHashMap.newLinkedHashMap(size);
            m.forEach(snapshot::put);
            if (!snapshot.isEmpty()) {
                values.putAll(snapshot);
            }
        }

        @SuppressWarnings("unchecked")
        private void putEntries(final Object[] entries) {
            if (entries.length == 0) {
                return;
            }
            final Map<K, V> destination = values;
            synchronized (destination) {
                for (int i = 0; i < entries.length; i += 2) {
                    destination.put((K) entries[i], (V) entries[i + 1]);
                }
            }
        }

        @Override
        public Properties<K, V> copy() {
            synchronized (values) {
                return super.copy();
            }
        }

        // A value's equality check can acquire an application lock, even when
        // the value is the search argument. Copy only the value references for a scan.
        @Override
        public boolean containsValue(final Object value) {
            if (value == null) {
                return values.containsValue(null);
            }

            for (final Object stored : values.values().toArray()) {
                if (Objects.equals(value, stored)) {
                    return true;
                }
            }
            return false;
        }

        // Map equality needs key lookups, unlike a linear traversal or a copy to a peer.
        private Map<K, V> snapshot() {
            synchronized (values) {
                return values.isEmpty() ? Collections.emptyMap() : new LinkedHashMap<>(values);
            }
        }

        // For a linear scan, copy alternating keys and values instead of a second hash table
        // and one node per mapping. A live Map.Entry could change after we release the lock.
        private Object[] snapshotEntries() {
            synchronized (values) {
                final int size = values.size();
                if (size == 0) {
                    return NO_ENTRIES;
                }

                final Object[] entries = new Object[Math.multiplyExact(size, 2)];
                int i = 0;
                for (final Map.Entry<K, V> entry : values.entrySet()) {
                    entries[i++] = entry.getKey();
                    entries[i++] = entry.getValue();
                }
                return entries;
            }
        }

        @Override
        public int hashCode() {
            final Object[] entries = snapshotEntries();
            int hash = 0;
            for (int i = 0; i < entries.length; i += 2) {
                hash += Objects.hashCode(entries[i]) ^ Objects.hashCode(entries[i + 1]);
            }
            return hash;
        }

        @Override
        public boolean equals(final Object obj) {
            if (this == obj) {
                return true;
            }

            if (!(obj instanceof final Map<?, ?> other)) {
                return false;
            }

            // Capture the two bags separately, without ever nesting their locks.
            return snapshot().equals(other instanceof final SynchronizedProperties<?, ?> sp ? sp.snapshot() : other);
        }

        @Override
        public String toString() {
            final Object[] entries = snapshotEntries();
            if (entries.length == 0) {
                return "{}";
            }

            final StringBuilder result = new StringBuilder().append('{');
            for (int i = 0; i < entries.length; i += 2) {
                if (i != 0) {
                    result.append(", ");
                }
                // Match AbstractMap's direct self-reference marker.
                final Object key = entries[i];
                final Object value = entries[i + 1];
                result.append(key == this ? "(this Map)" : key).append('=').append(value == this ? "(this Map)" : value);
            }
            return result.append('}').toString();
        }
    }

    /**
     * Default time-to-live for cache entries, in milliseconds.
     * Used when {@link #put(Object, Object)} is called without an explicit TTL.
     */
    protected final long defaultLiveTime;

    /**
     * Default maximum idle time for cache entries, in milliseconds.
     * Used when {@link #put(Object, Object)} is called without an explicit idle time.
     */
    protected final long defaultMaxIdleTime;

    /**
     * Creates an {@code AbstractCache} with default expiration times.
     * Uses {@link Cache#DEFAULT_LIVE_TIME} (3 hours) and
     * {@link Cache#DEFAULT_MAX_IDLE_TIME} (30 minutes) as the default TTL
     * and idle time for entries added without explicit expiration settings.
     */
    protected AbstractCache() {
        this(DEFAULT_LIVE_TIME, DEFAULT_MAX_IDLE_TIME);
    }

    /**
     * Creates an {@code AbstractCache} with the supplied default expiration times.
     * These values are passed as the requested defaults when entries are added via
     * {@link #put(Object, Object)}. A concrete adapter may ignore expiration controls that its
     * backing cache does not support; see {@link Cache#put(Object, Object, long, long)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with 1 hour TTL and 15 minutes idle time
     * AbstractCache<String, User> cache = new MyCache<>(3600000L, 900000L);
     * }</pre>
     *
     * @param defaultLiveTime default TTL in milliseconds for new entries (use 0 or any non-positive value for no expiration)
     * @param defaultMaxIdleTime default max idle time in milliseconds for new entries (use 0 or any non-positive value for no idle timeout)
     */
    protected AbstractCache(final long defaultLiveTime, final long defaultMaxIdleTime) {
        this.defaultLiveTime = defaultLiveTime;
        this.defaultMaxIdleTime = defaultMaxIdleTime;
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation delegates to {@link #getOrNull(Object)} and wraps the result via
     * {@link Optional#ofNullable(Object)}. Consequently, if a concrete cache permits a key to be
     * explicitly mapped to {@code null}, this method returns an empty optional for that mapping.
     * Such a mapping is distinguishable from absence only if the concrete implementation's
     * {@link #containsKey(Object)} contract says so. Subclasses that need different semantics
     * should override {@link #getOrNull(Object)} rather than this method.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.put("k", "v");                       // seed an entry
     *
     * Optional<String> hit = cache.get("k");
     * hit.isPresent();                           // returns true
     * hit.get();                                 // returns "v"
     *
     * // Edge: missing key yields an empty Optional, not null.
     * Optional<String> miss = cache.get("absent");
     * miss.isPresent();                          // returns false
     * miss.orElse("fallback");                   // returns "fallback"
     * }</pre>
     *
     * @throws IllegalStateException {@inheritDoc}
     * @throws IllegalArgumentException {@inheritDoc}
     * @throws RuntimeException if the delegated cache operation propagates a backend, serialization, or loading failure
     */
    @Override
    public Optional<V> get(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return Optional.ofNullable(getOrNull(key));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation delegates to {@link #put(Object, Object, long, long)} using the
     * {@code defaultLiveTime} and {@code defaultMaxIdleTime} configured at construction time.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     *
     * // Stores using the construction-time defaults (3h live, 30min idle by default).
     * boolean stored = cache.put("k", "v");      // returns true
     * cache.get("k").get();                      // returns "v"
     *
     * // Re-putting the same key overwrites the existing value.
     * cache.put("k", "v2");                      // returns true
     * cache.get("k").get();                      // returns "v2"
     * }</pre>
     *
     * @throws IllegalStateException {@inheritDoc}
     * @throws IllegalArgumentException {@inheritDoc}
     * @throws UnsupportedOperationException {@inheritDoc}
     * @throws RejectedExecutionException {@inheritDoc}
     * @throws RuntimeException if the delegated cache operation propagates a backend write, serialization, or cache callback failure
     * @throws StackOverflowError if Kryo serialization in the delegated put (a Kryo-backed distributed client,
     *         or an off-heap cache's default serializer) encounters a cycle made only of collections, maps, or
     *         arrays in {@code value}
     */
    @Override
    public boolean put(final K key, final V value) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException,
            RejectedExecutionException, RuntimeException, StackOverflowError {
        return put(key, value, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #get(Object)} on {@link #asyncExecutor}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.put("k", "v");                       // seed an entry
     *
     * ContinuableFuture<Optional<String>> f = cache.asyncGet("k");
     * Optional<String> hit = f.get();            // throws InterruptedException, ExecutionException
     * hit.isPresent();                           // returns true
     * hit.get();                                 // returns "v"
     *
     * // Edge: missing key resolves to an empty Optional.
     * cache.asyncGet("absent").get().isPresent();  // returns false
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<Optional<V>> asyncGet(final K key) throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> get(key));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #getOrNull(Object)} on {@link #asyncExecutor}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.put("k", "v");                       // seed an entry
     *
     * ContinuableFuture<String> f = cache.asyncGetOrNull("k");
     * f.get();                                   // returns "v"; throws InterruptedException, ExecutionException
     *
     * // Edge: missing key resolves to null (no Optional wrapper).
     * cache.asyncGetOrNull("absent").get();      // returns null
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<V> asyncGetOrNull(final K key) throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> getOrNull(key));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #put(Object, Object)} on {@link #asyncExecutor}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     *
     * // Stores asynchronously using the construction-time default expiration.
     * ContinuableFuture<Boolean> f = cache.asyncPut("k", "v");
     * f.get();                                   // returns true; throws InterruptedException, ExecutionException
     * cache.getOrNull("k");                      // returns "v"
     *
     * // Overwriting an existing key also completes with true.
     * cache.asyncPut("k", "v2").get();           // returns true
     * cache.getOrNull("k");                      // returns "v2"
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<Boolean> asyncPut(final K key, final V value) throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> put(key, value));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #put(Object, Object, long, long)} on
     * {@link #asyncExecutor}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     *
     * // Stores asynchronously with an explicit 5s live time and 5s idle time.
     * ContinuableFuture<Boolean> f = cache.asyncPut("k", "v", 5000L, 5000L);
     * f.get();                                   // returns true; throws InterruptedException, ExecutionException
     * cache.getOrNull("k");                      // returns "v"
     *
     * // Edge: liveTime <= 0 means no expiration by TTL.
     * cache.asyncPut("forever", "v", 0L, 0L).get();  // returns true
     * cache.getOrNull("forever");                    // returns "v"
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<Boolean> asyncPut(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> put(key, value, liveTime, maxIdleTime));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #remove(Object)} on {@link #asyncExecutor}
     * and completes the returned future with a {@code null} result when the removal finishes.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.put("k", "v");                       // seed an entry
     *
     * ContinuableFuture<Void> f = cache.asyncRemove("k");
     * f.get();                                   // returns null (Void); throws InterruptedException, ExecutionException
     * cache.getOrNull("k");                      // returns null (entry removed)
     *
     * // Edge: removing an absent key still completes normally with a null result.
     * cache.asyncRemove("absent").get();         // returns null
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<Void> asyncRemove(final K key) throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> {
            remove(key);

            return null;
        });
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation submits a call to {@link #containsKey(Object)} on {@link #asyncExecutor}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.put("k", "v");                       // seed an entry
     *
     * ContinuableFuture<Boolean> f = cache.asyncContainsKey("k");
     * f.get();                                   // returns true; throws InterruptedException, ExecutionException
     *
     * // Edge: key never stored resolves to false.
     * cache.asyncContainsKey("absent").get();    // returns false
     * }</pre>
     *
     * @throws IllegalStateException if the shared {@link #asyncExecutor} has been explicitly shut down
     * @throws RejectedExecutionException if its backing thread pool rejects the task, including during JVM shutdown
     */
    @Override
    public ContinuableFuture<Boolean> asyncContainsKey(final K key) throws IllegalStateException, RejectedExecutionException {
        return asyncExecutor.execute(() -> containsKey(key));
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation returns the {@link #properties} instance held by this cache.
     * Individual map operations are synchronized. Bulk updates snapshot mutable sources before
     * locking the destination. Equality, hashing, formatting, and
     * {@code containsValue} take shallow snapshots before invoking methods on property values.
     * Comparing two cache property bags takes a separate snapshot of each.
     * Conditional {@code remove} and {@code replace} compare values outside the lock and
     * may repeat the comparison if another writer changes the mapping.
     * {@code forEach} visits a shallow snapshot in insertion order, outside the lock.
     * Changes to the map during the traversal are visible to subsequent calls.
     * Callbacks passed to {@code compute}, {@code merge},
     * {@code replaceAll} and related methods run under the map lock, as can callbacks on live
     * collection views. Keep them short and avoid acquiring other locks in them.
     * Iterators, spliterators, streams and individual {@link Map.Entry} objects from the
     * live collection views are unsafe during concurrent mutation. Use {@link Properties#copy()}
     * for a stable traversal and the map's {@code replace} methods for concurrent updates.
     *
     * <p>The property bag accepts {@code null} names and values. Passing a {@code null} action or
     * callback function to {@code forEach}, {@code replaceAll}, {@code computeIfAbsent},
     * {@code computeIfPresent}, {@code compute}, or {@code merge} throws
     * {@link IllegalArgumentException}. As specified by {@link java.util.Map#merge},
     * {@code merge} still rejects a {@code null} incoming value with {@link NullPointerException}; a
     * {@code null} result from a remapping function removes the mapping.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     *
     * Properties<String, Object> props = cache.getProperties();
     * props.isEmpty();                           // returns true (no properties set yet)
     *
     * // The same backing instance is returned on each call and reflects later writes.
     * cache.setProperty("region", "us-east");          // returns null (no previous mapping)
     * boolean same = cache.getProperties() == props;   // true (same instance)
     * cache.getProperties().get("region");             // returns "us-east"
     * }</pre>
     *
     */
    @Override
    public Properties<String, Object> getProperties() {
        return properties;
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation looks up the value in {@link #properties} and returns it
     * via an unchecked cast to {@code T}. A {@code null} property name is accepted.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.setProperty("ttlSeconds", 60);       // returns null (no previous mapping)
     *
     * Integer ttl = cache.getProperty("ttlSeconds");
     * ttl.intValue();                            // returns 60
     *
     * // Edge: an unset property returns null (regardless of the inferred type T).
     * String missing = cache.getProperty("absent");  // returns null
     * }</pre>
     *
     */
    @MayReturnNull
    @SuppressWarnings("unchecked")
    @Override
    public <T> T getProperty(final String propName) {
        return (T) properties.get(propName);
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation writes the value to {@link #properties} and returns the
     * previous value via an unchecked cast to {@code T}. This method throws
     * {@link IllegalStateException} when the cache is closed. Implementations such as
     * {@link LocalCache} also reject writes during close, before {@link #isClosed()}
     * returns {@code true}. The read accessors ({@link #getProperty(String)},
     * {@link #getProperties()}) remain usable after close. The mutable map returned by
     * {@code getProperties()} is deliberately exposed directly, so callers that mutate that map
     * bypass this convenience method's lifecycle check.
     * A {@code null} property name or value is accepted while the cache is open.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     *
     * // First write for a name has no previous mapping.
     * String prev1 = cache.setProperty("name", "alpha");  // returns null
     * cache.getProperty("name");                          // returns "alpha"
     *
     * // Re-setting the same name returns the value it replaced.
     * String prev2 = cache.setProperty("name", "beta");   // returns "alpha"
     * cache.getProperty("name");                          // returns "beta"
     * }</pre>
     *
     * @throws IllegalStateException if this cache is closed or rejects mutations while closing
     */
    @MayReturnNull
    @SuppressWarnings("unchecked")
    @Override
    public <T> T setProperty(final String propName, final Object propValue) throws IllegalStateException {
        assertNotClosedForPropertyMutation();

        return (T) properties.put(propName, propValue);
    }

    /**
     * {@inheritDoc}
     *
     * <p>This base implementation removes the entry from {@link #properties} and returns the
     * removed value via an unchecked cast to {@code T}. Like {@link #setProperty(String, Object)},
     * this method throws {@link IllegalStateException} if the cache is closed or rejects
     * mutations while closing. Removing through the mutable map returned by
     * {@link #getProperties()} bypasses this method's lifecycle check.
     * A {@code null} property name is accepted while the cache is open.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, String> cache = new LocalCache<>(100, 0);
     * cache.setProperty("foo", "bar");           // returns null (no previous mapping)
     *
     * String removed = cache.removeProperty("foo");   // returns "bar", the previous value
     * cache.getProperty("foo");                       // returns null (entry removed)
     *
     * // Edge: removing a name that was never set returns null.
     * cache.removeProperty("never-set");         // returns null
     * }</pre>
     *
     * @throws IllegalStateException if this cache is closed or rejects mutations while closing
     */
    @MayReturnNull
    @SuppressWarnings("unchecked")
    @Override
    public <T> T removeProperty(final String propName) throws IllegalStateException {
        assertNotClosedForPropertyMutation();

        return (T) properties.remove(propName);
    }

    private static final Class<?> IMMUTABLE_MAP_1_CLASS = Map.of("k", "v").getClass();
    private static final Class<?> IMMUTABLE_MAP_N_CLASS = Map.of("k1", "v1", "k2", "v2").getClass();
    private static final Class<?> IMMUTABLE_SET_12_CLASS = Set.of("k").getClass();
    private static final Class<?> IMMUTABLE_SET_N_CLASS = Set.of("a", "b", "c").getClass();

    private static boolean isImmutableJdkMap(final Class<?> cls) {
        return cls == IMMUTABLE_MAP_N_CLASS || cls == IMMUTABLE_MAP_1_CLASS;
    }

    static void validateKeys(final Set<?> keys) {
        final Class<?> cls = N.checkArgNotNull(keys, cs.keys).getClass();
        // Set.of/Set.copyOf reject nulls at construction. A ConcurrentHashMap key view
        // also forbids them and may be expensive to traverse just for validation.
        if (cls != IMMUTABLE_SET_N_CLASS && cls != IMMUTABLE_SET_12_CLASS && cls != ConcurrentHashMap.KeySetView.class) {
            N.checkElementNotNull(keys, cs.keys);
        }
    }

    /**
     * Validates that no key or value in {@code entries} is {@code null}, skipping traversal for
     * map types whose contract already forbids {@code null} keys and values.
     * Kept on {@code AbstractCache} so optional backends (e.g., {@link CaffeineCache} and
     * {@link Ehcache}) share the check without triggering classloading of each other's dependencies.
     */
    static void validateNonNullEntries(final Map<?, ?> entries) {
        if (entries.isEmpty() || isNullKeyAndValueForbiddingMap(entries)) {
            return;
        }

        entries.forEach(AbstractCache::validateEntry);
    }

    static void validateEntry(final Object key, final Object value) {
        if (key == null) {
            throw new IllegalArgumentException("null key is found in entries");
        }
        if (value == null) {
            throw new IllegalArgumentException("null value is found in entries");
        }
    }

    private static boolean isNullKeyAndValueForbiddingMap(final Map<?, ?> map) {
        final Class<?> cls = map.getClass();
        return cls == ConcurrentHashMap.class || cls == ConcurrentSkipListMap.class || cls == Hashtable.class || isImmutableJdkMap(cls);
    }

    /**
     * Rejects property changes after close and, for implementations that distinguish
     * the closing state, while close is in progress. Property reads remain available.
     *
     * @throws IllegalStateException if {@link #isClosingOrClosed()} returns {@code true}
     */
    private void assertNotClosedForPropertyMutation() throws IllegalStateException {
        if (isClosingOrClosed()) {
            throw new IllegalStateException("This cache has been closed");
        }
    }

    boolean isClosingOrClosed() {
        return isClosed();
    }
}
