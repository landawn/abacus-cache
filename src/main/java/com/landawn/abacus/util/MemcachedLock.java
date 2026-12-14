/*
 * Copyright (c) 2015, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.util;

import java.util.function.Supplier;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.cache.SpyMemcached;
import com.landawn.abacus.cache.cs;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

import net.spy.memcached.FailureMode;

/**
 * A distributed lock implementation using Memcached as the coordination service.
 * This class provides a simple distributed locking mechanism that can be used to coordinate
 * access to shared resources across multiple JVMs or servers. It leverages Memcached's atomic
 * add operation so that, while the lock key remains present, only one client can acquire it.
 * The lease-safety limitations below explain why key loss or expiry can still create overlapping
 * holders.
 *
 * <p>Key features:
 * <ul>
 * <li>Best-effort lease exclusion across multiple processes while the lock key remains present</li>
 * <li>Automatic lock expiration to prevent deadlocks</li>
 * <li>Optional value storage with the lock</li>
 * <li>One atomic add per acquisition attempt, without polling for the current holder to release</li>
 * </ul>
 *
 * <p>Leases are non-reentrant and provide no queue or fairness guarantee. An empty byte array
 * represents a lease without metadata. {@link #get(Object)} returns {@code null} both for that
 * marker and for an absent lease. Use {@link #isLocked(Object)} for a snapshot of key presence
 * and {@link #tryLock(Object, long)} to compete for the lease.
 *
 * <p>Reserve a distinct namespace for leases, either by passing a prefix to
 * {@link #MemcachedLock(String, String)} / {@link #MemcachedLock(String, String, long)} or by
 * overriding {@link #toKey(Object)}. Any cache entry or native counter under the same key can block
 * acquisition and be deleted on release. Some serialized metadata can also be interpreted and
 * modified as a decimal counter. Readers of lease metadata must use compatible transcoders; in
 * particular, a value-less lock written with one transcoder (Kryo vs. Java serialization) may fail
 * to decode or fail to normalize to {@code null} when read via {@link #get(Object)} by a client
 * using a different transcoder.
 *
 * <p><b>&#9888;&#65039; Lease safety limitation:</b> this is a best-effort, expiring lease rather than a
 * correctness-grade distributed lock. The classic memcached text protocol used by the underlying
 * client has no atomic compare-and-delete operation (memcached offers one only through its binary
 * protocol's CAS-checked delete or its meta protocol, neither of which the text-protocol connection
 * created by {@link SpyMemcached} uses), so {@link #tryUnlock(Object)} deletes the key without
 * proving ownership. If a holder pauses longer than
 * the TTL, another client can acquire the expired key and the original holder can subsequently
 * delete that newer lease. Memcached eviction, restart, failover, or a global flush may also remove
 * the key before its TTL, allowing overlapping holders even without a pause. Lease operations
 * stay on the target's primary server when it disconnects. All participants must use the same
 * server list in the same order and the same key mapping. Changing either while leases are
 * outstanding can put the same lease on two different servers. Memcached also checks
 * expiry against a clock with one-second resolution, so a lease can end up to about a second before
 * its rounded-up TTL elapses; leave that margin when choosing a TTL. Do not use this class
 * where overlapping critical sections could corrupt data; prefer a coordination system with
 * ownership tokens/fencing and atomic conditional release.
 *
 * <p><b>No ownership-safe renewal.</b> This class intentionally has no lease-renewal method. Calling
 * {@link SpyMemcached#replace(String, Object, long)} through {@link #client()} cannot atomically prove that
 * the lease still belongs to the caller. After expiry and reacquisition it could overwrite another
 * holder's lease. Choose a TTL that covers the critical section, or use a lock service with atomic
 * token-checked renewal and fencing.
 *
 * <p>Example usage:
 * <pre>{@code
 * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
 *     // Simple lock without value
 *     if (lock.tryLock("resource1", 30000)) { // 30-second TTL on the lock
 *         try {
 *             performExclusiveOperation();
 *         } finally {
 *             lock.unlockQuietly("resource1"); // operational release failures are logged
 *         }
 *     } else {
 *         System.out.println("Could not acquire lock");
 *     }
 *
 *     // Lock with associated diagnostic value
 *     String lockHolder = "server-1"; // stable diagnostic identifier for this process
 *     if (lock.tryLock("resource2", lockHolder, 60000)) {
 *         try {
 *             String currentHolder = lock.get("resource2");
 *             System.out.println("Lock held by: " + currentHolder);
 *         } finally {
 *             lock.unlockQuietly("resource2");
 *         }
 *     }
 * }
 * }</pre>
 *
 * <p><b>Lifecycle &amp; resource management:</b> Each {@code MemcachedLock} owns an underlying
 * {@link SpyMemcached} client with a dedicated non-daemon network I/O thread and open TCP sockets.
 * Instances are intended to be long-lived and shared across threads rather than created per lock
 * acquisition. Because the underlying I/O thread is non-daemon, an application that relies on the JVM
 * exiting when its own threads finish must call {@link #close()} or {@link #close(long)} first.
 *
 * <p><b>Thread Safety:</b> The base implementation is thread-safe and multiple threads can safely
 * call methods on the same instance. A subclass must keep any {@link #toKey(Object)} override
 * thread-safe and deterministic for that guarantee to hold. The lock itself is not reentrant.
 * {@link #close()} and {@link #close(long)} publish the closed state before shutting down the
 * client, so ordinary operations begun after close starts fail with {@link IllegalStateException}
 * ({@link #unlockQuietly(Object)} instead logs at {@code WARN} and reports {@code false}); an
 * already in-flight operation may still surface the underlying client's shutdown exception.
 * Ordinary operations check this terminal state before validating arguments or deriving a key,
 * then check again before contacting the client in case {@link #toKey(Object)} overlapped with
 * shutdown. The quiet-release method deliberately validates its target and derived key first, then
 * maps a closed state to {@code false}; deterministic programming errors are not swallowed as
 * transient release failures. All derived keys must contain well-formed UTF-16. Unpaired
 * surrogates are rejected because replacing them during UTF-8 encoding could acquire or release
 * another target's lease.
 *
 * @param <K> the type of lock identifiers used as keys (typically String)
 * @param <V> the type of optional metadata values associated with locks
 * @see SpyMemcached
 */
public class MemcachedLock<K, V> implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(MemcachedLock.class);

    private final SpyMemcached<V> mc;

    private final String keyPrefix;

    private final Object closeLock = new Object();

    /** Published before client shutdown so operations begun during close fail deterministically. */
    private volatile boolean isClosed;

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) with the
     * default operation timeout ({@link SpyMemcached#DEFAULT_TIMEOUT}) and no key prefix.
     * Multiple {@code host:port} addresses may be separated by commas, whitespace, or both. Each
     * lock key lives on one of them. If that server is unavailable, the client queues the request
     * for it until reconnection or timeout. It never redirects a lease to another server.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Both clients are closed when the block exits.
     * try (MemcachedLock<String, String> single = new MemcachedLock<>("localhost:11211");
     *         MemcachedLock<String, String> multi = new MemcachedLock<>("server1:11211,server2:11211")) {
     *     // acquire and release leases through single or multi
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank, contains
     *         no valid {@code host:port} addresses (e.g., a missing or out-of-range port), contains an
     *         address with port {@code 0}, or names a host that cannot be resolved (rejected before any
     *         client connection resources are created)
     * @throws UncheckedIOException if creating the local client selector or sockets fails. Because connections
     *         are established asynchronously by the underlying SpyMemcached IO thread, a resolvable but unreachable or down server
     *         does <b>not</b> fail construction; operations against it fail later with timeouts.
     * @see #MemcachedLock(String, long)
     * @see #MemcachedLock(String, String)
     * @see #MemcachedLock(String, String, long)
     */
    public MemcachedLock(final String serverUrl) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, null, SpyMemcached.DEFAULT_TIMEOUT, false);
    }

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) with a
     * custom per-operation timeout and no key prefix.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", 3000L)) {
     *     if (lock.tryLock("resource1", 30000L)) {
     *         lock.unlockQuietly("resource1");
     *     }
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param timeout the per-operation timeout in milliseconds for underlying Memcached commands;
     *                must be positive
     * @throws IllegalArgumentException if {@code serverUrl} is invalid as described by
     *         {@link #MemcachedLock(String)}, or if {@code timeout} is not positive
     * @throws UncheckedIOException if creating the local client selector or sockets fails
     * @see #MemcachedLock(String, String, long)
     */
    public MemcachedLock(final String serverUrl, final long timeout) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, null, timeout, false);
    }

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) that
     * prepends {@code keyPrefix} to every key generated by the default {@link #toKey(Object)}
     * implementation, using the default operation timeout ({@link SpyMemcached#DEFAULT_TIMEOUT}).
     *
     * <p>Use this constructor to isolate lock keys from ordinary cache entries and other lock
     * groups without subclassing {@link #toKey(Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:orders:")) {
     *     if (lock.tryLock("order-42", 30000L)) { // stored under Memcached key "lock:orders:order-42"
     *         lock.unlockQuietly("order-42");
     *     }
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param keyPrefix non-empty namespace prefix prepended by {@link #toKey(Object)}; must be a
     *                  valid Memcached key fragment accepted by {@link SpyMemcached#checkKey(String)}
     * @throws IllegalArgumentException if {@code serverUrl} is invalid as described by
     *         {@link #MemcachedLock(String)}, or if {@code keyPrefix} is {@code null}, empty,
     *         contains an unpaired UTF-16 surrogate, exceeds 250 UTF-8 bytes, or contains a space,
     *         CR, LF, or NUL byte
     * @throws UncheckedIOException if creating the local client selector or sockets fails
     * @see #MemcachedLock(String, String, long)
     */
    public MemcachedLock(final String serverUrl, final String keyPrefix) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, keyPrefix, SpyMemcached.DEFAULT_TIMEOUT, true);
    }

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) with both a
     * namespace {@code keyPrefix} and a custom per-operation {@code timeout}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:orders:", 3000L)) {
     *     if (lock.tryLock("order-42", 30000L)) {
     *         lock.unlockQuietly("order-42");
     *     }
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param keyPrefix non-empty namespace prefix prepended by {@link #toKey(Object)}; must be a
     *                  valid Memcached key fragment accepted by {@link SpyMemcached#checkKey(String)}
     * @param timeout the per-operation timeout in milliseconds for underlying Memcached commands;
     *                must be positive
     * @throws IllegalArgumentException if {@code serverUrl} is invalid as described by
     *         {@link #MemcachedLock(String)}, if {@code keyPrefix} is invalid as described by
     *         {@link #MemcachedLock(String, String)}, or if {@code timeout} is not positive
     * @throws UncheckedIOException if creating the local client selector or sockets fails
     */
    public MemcachedLock(final String serverUrl, final String keyPrefix, final long timeout) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, keyPrefix, timeout, true);
    }

    private MemcachedLock(final String serverUrl, final String keyPrefix, final long timeout, final boolean requireKeyPrefix) {
        N.checkArgNotBlank(serverUrl, cs.serverUrl);
        if (requireKeyPrefix) {
            N.checkArgNotNull(keyPrefix, cs.keyPrefix);
            SpyMemcached.checkKey(keyPrefix);
        }
        N.checkArgPositive(timeout, cs.timeout);

        // The default Redistribute policy could send an add to another server where this
        // lease is absent, even while the primary is just finishing its initial connection.
        mc = new SpyMemcached<>(serverUrl, timeout, FailureMode.Retry);
        this.keyPrefix = keyPrefix;
    }

    /**
     * Attempts to acquire a lock on the specified target for the given duration.
     * This method stores a value-less marker (an empty byte array) as the lock value.
     * The lock will be automatically released after the specified live time expires, ensuring that
     * locks don't persist indefinitely if a holder crashes or fails to release them.
     *
     * <p>This method submits one atomic add and never polls for the lease. It blocks the
     * calling thread for the Memcached round-trip, which may include reconnecting to the primary.
     * The response wait is bounded by the client's operation timeout (one second by default),
     * and enqueueing the command can additionally block, for up to spymemcached's
     * 10-second default queue block time, while the client's operation queue is full. If the lock
     * is already held by another client, this method returns {@code false} without retrying. The requested
     * {@code liveTime} is converted to Memcached's second-granularity TTL before being forwarded
     * to the server, so sub-second values are rounded up to the next second.
     * The implementation uses Memcached's atomic add operation so only one client can acquire the
     * key while it remains present; expiry or key loss is subject to the lease limitations above.
     * Unlike the release methods, acquisition does not clear the caller's interrupt status: on an
     * already-interrupted thread spymemcached refuses the command before sending it, so this method
     * throws a {@code RuntimeException} without acquiring the lock, and the status stays set.
     *
     * <p>Important considerations:
     * <ul>
     * <li>The lock is not reentrant - the same client cannot acquire the same lock twice</li>
     * <li>Choose an appropriate liveTime to balance between deadlock prevention and operational needs</li>
     * <li>Always make a best-effort release in a finally block so contenders need not wait for TTL expiry</li>
     * <li><b>Memcached TTL upper bound:</b> Memcached treats any TTL greater than 30 days
     *     (2,592,000 seconds = 2,592,000,000 ms) as an <em>absolute Unix timestamp</em>.
     *     The underlying {@link SpyMemcached} adapter converts longer relative {@code liveTime}
     *     values to absolute expiration timestamps before sending them to Memcached; clock skew
     *     between the client and server then directly shifts the effective expiration time.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Basic lock usage with 30-second TTL (30000 ms -> 30 s on the server)
     *     if (lock.tryLock("resource1", 30000)) {
     *         try {
     *             performOperation();
     *         } finally {
     *             lock.unlockQuietly("resource1"); // operational release failures are logged
     *         }
     *     } else {
     *         System.out.println("Failed to acquire lock - already held by another process");
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource on which to acquire the lock (must not be null)
     * @param liveTime the time-to-live in milliseconds before the lock automatically expires. Must be
     *                 positive: a zero or non-expiring lock is disallowed because it would risk a
     *                 permanent deadlock if the holder died before releasing it. This is a deliberate
     *                 exception to the lenient TTL handling used by the cache {@code put} APIs. Converted
     *                 to whole seconds for Memcached, with fractional seconds rounded up (leave at least a
     *                 one-second margin for Memcached's whole-second clock resolution); values whose
     *                 absolute expiration exceeds Memcached's signed 32-bit field are rejected.
     * @return {@code true} if the lock was acquired or {@code false} if Memcached replied {@code NOT_STORED}.
     *         An unexpected reply raises an exception because the acquisition outcome is unknown.
     * @throws IllegalStateException if this lock client has been closed or is being closed
     * @throws IllegalArgumentException if {@code target} is {@code null}; if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client — empty, longer than 250 bytes (UTF-8), or containing a
     *         space, CR, LF, or NUL byte (the default {@code toKey} uses the target's string form verbatim,
     *         so composite targets whose string representation is JSON-like (maps, beans) typically need a
     *         sanitizing {@code toKey} override); or if {@code liveTime} is not positive or cannot be
     *         represented by Memcached's expiration field
     * @throws RuntimeException if key conversion fails, or if the Memcached operation fails. After
     *         command dispatch the lock state can be indeterminate: the {@code add} command may have reached
     *         the server even though its response was lost or timed out, in which case the lock IS held server-side (under this
     *         client's marker) until the TTL expires unless something releases it (the failed caller cannot tell that it holds the lock).
     *         Prefer short TTLs where this matters for availability.
     * @see #tryLock(Object, Object, long)
     * @see #tryUnlock(Object)
     */
    public boolean tryLock(final K target, final long liveTime) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return tryLock(target, null, liveTime);
    }

    /**
     * Attempts to acquire a lock on the specified target with an associated value.
     * This method allows storing additional information with the lock, such as the
     * identity of the lock holder or lock metadata. The lock will be automatically
     * released after the specified live time expires. The requested live time is converted to
     * whole seconds (rounded up if needed) before being sent to Memcached. The implementation uses
     * Memcached's atomic {@code add} operation, which only succeeds if the key
     * doesn't already exist, providing mutual exclusion while the lease key remains present.
     *
     * <p>Use {@link #get(Object)} to inspect the stored metadata while the lease exists.
     * The value is diagnostic only. Another client can acquire the lease between that read
     * and a subsequent action.
     *
     * <p>Common use cases for the value parameter:
     * <ul>
     * <li>Storing the hostname or IP address of the lock holder</li>
     * <li>Recording the thread ID or process ID that acquired the lock</li>
     * <li>Storing a timestamp of when the lock was acquired</li>
     * <li>Adding contextual information for debugging distributed systems</li>
     * </ul>
     *
     * <p><b>Memcached TTL upper bound:</b> Memcached treats any TTL greater than 30 days
     * (2,592,000 seconds = 2,592,000,000 ms) as an <em>absolute Unix timestamp</em>.
     * The underlying {@link SpyMemcached} adapter converts longer relative {@code liveTime}
     * values to absolute expiration timestamps before sending them to Memcached; clock skew
     * between the client and server then directly shifts the effective expiration time.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Example 1: Store hostname with lock (60000 ms -> 60 s TTL)
     *     String lockHolder = "server-1"; // stable diagnostic identifier for this process
     *     if (lock.tryLock("resource1", lockHolder, 60000)) {
     *         try {
     *             System.out.println("Lock acquired by: " + lock.get("resource1"));
     *         } finally {
     *             lock.unlockQuietly("resource1");
     *         }
     *     } else {
     *         System.out.println("Lock is held by: " + lock.get("resource1"));
     *     }
     * }
     *
     * // Example 2: Store structured metadata (V must be a compatible type,
     * // e.g., MemcachedLock<String, Map<String, Object>>)
     * try (MemcachedLock<String, Map<String, Object>> metaLock = new MemcachedLock<>("localhost:11211")) {
     *     Map<String, Object> metadata = new HashMap<>();
     *     metadata.put("host", "server1");
     *     metadata.put("thread", Thread.currentThread().getName());
     *     metadata.put("timestamp", System.currentTimeMillis());
     *     if (metaLock.tryLock("resource2", metadata, 30000)) {
     *         try {
     *             Map<String, Object> current = metaLock.get("resource2"); // diagnostic snapshot
     *         } finally {
     *             metaLock.unlockQuietly("resource2");
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource on which to acquire the lock (must not be null)
     * @param value diagnostic metadata for the lease. Both {@code null} and an empty byte array
     *              represent a lease without metadata and read back as {@code null}.
     * @param liveTime the time-to-live in milliseconds before the lock automatically expires (must be positive;
     *                 converted to whole seconds for Memcached, with fractional seconds rounded up — leave at least
     *                 a one-second margin for Memcached's whole-second clock resolution;
     *                 rejected if its absolute expiration exceeds Memcached's signed 32-bit field)
     * @return {@code true} if the lock was acquired or {@code false} if Memcached replied {@code NOT_STORED}.
     *         An unexpected reply raises an exception because the acquisition outcome is unknown.
     * @throws IllegalStateException if this lock client has been closed or is being closed
     * @throws IllegalArgumentException if {@code target} is {@code null}; if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client — empty, longer than 250 bytes (UTF-8), or containing a
     *         space, CR, LF, or NUL byte (the default {@code toKey} uses the target's string form verbatim,
     *         so composite targets whose string representation is JSON-like (maps, beans) typically need a
     *         sanitizing {@code toKey} override); if {@code liveTime} is not positive or cannot be
     *         represented by Memcached's expiration field; or if the client's transcoder rejects
     *         {@code value} before anything is sent (for example, spymemcached's default transcoder
     *         rejects a non-{@code Serializable} value, and either transcoder rejects an encoded form
     *         larger than its maximum size), in which case no lock was acquired
     * @throws RuntimeException if key conversion fails; if the client's transcoder fails to serialize
     *         {@code value} for another reason (for example, a {@code KryoException} for a cycle through
     *         object fields), in which case nothing was sent and no lock was acquired; or if the Memcached
     *         operation fails. Transcoder and Memcached failures are wrapped in a {@code RuntimeException}
     *         whose cause is the exception raised by the underlying client. After command dispatch the lock state can be indeterminate: the {@code add}
     *         command may have reached the server even though its response was lost or timed out, in which case the lock IS held server-side (under this
     *         client's value) until the TTL expires unless something releases it (the failed caller cannot tell that it holds the lock).
     *         Prefer short TTLs where this matters for availability.
     * @throws StackOverflowError if the bundled Kryo transcoder attempts to serialize a cyclic collection, map, or object array in {@code value}
     * @see #tryLock(Object, long)
     * @see #get(Object)
     * @see #tryUnlock(Object)
     */
    @SuppressWarnings("unchecked")
    public boolean tryLock(final K target, final V value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertOpen();
        N.checkArgNotNull(target, cs.target);
        N.checkArgPositive(liveTime, cs.liveTime);
        final String key = validatedKey(target);
        assertOpen();

        final V lockValue = value == null ? (V) N.EMPTY_BYTE_ARRAY : value;

        try {
            final boolean acquired = mc.add(key, lockValue, liveTime);

            debug(() -> acquired ? "Acquired lock for key: " + key + " (liveTime=" + liveTime + "ms)" : "Lock already held for key: " + key);
            return acquired;
        } catch (final IllegalArgumentException e) {
            throw e;
        } catch (final Exception e) {
            // A custom client can propagate a checked interruption just as it can on release.
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }

            // Propagate shutdown IllegalStateException unwrapped when close() raced with this call,
            // without misclassifying operational IllegalStateExceptions (e.g., queue full or unexpected reply).
            if (isShutdownFailure(e)) {
                throw (IllegalStateException) e;
            }

            warn(e, () -> "Memcached lock acquisition failed for key: " + key + " (liveTime=" + liveTime + " ms); "
                    + (isPreDispatchFailure(e) ? "command was rejected before dispatch"
                            : "if dispatched to Memcached, acquisition state may be indeterminate"));

            throw new RuntimeException("Failed to acquire lock for key: " + key, e);
        }
    }

    /**
     * Checks whether a lock is currently held on the specified target.
     * This method checks the presence of the key without deserializing lock metadata.
     * Even an unreadable value or a stored {@code null} blocks an atomic add and counts as held.
     * A temporary server error fails the check without reporting the lease as available.
     *
     * <p><b>&#9888;&#65039; Point-in-time observation:</b> Due to the distributed nature and timing, a lock could expire or be
     * acquired between checking and subsequent operations. This is a point-in-time check
     * and should not be relied upon for critical synchronization logic. Always use the
     * return value of {@link #tryLock(Object, long)} or {@link #tryLock(Object, Object, long)}
     * to determine if you successfully acquired the lock rather than checking first with
     * this method.
     *
     * <p>This method is primarily useful for:
     * <ul>
     * <li>Monitoring and diagnostics</li>
     * <li>Logging and alerting when resources are locked</li>
     * <li>Non-critical decision making where race conditions are acceptable</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Example 1: Check lock status for monitoring
     *     if (lock.isLocked("resource1")) {                         // true if the key exists (even a value-less lock counts as held)
     *         System.out.println("Resource is currently locked");   // reached when isLocked() returned true
     *     } else {                                                  // false: no key present
     *         System.out.println("Resource is available");          // reached when isLocked() returned false
     *     }
     *
     *     // Example 2: INCORRECT usage - race condition
     *     if (!lock.isLocked("resource1")) {       // point-in-time check only; not atomic with the lock below
     *         // Lock could be acquired by another process here!
     *         boolean acquired = lock.tryLock("resource1", 30000); // another process may have raced in
     *         if (acquired) lock.unlockQuietly("resource1");       // cleanup; the pre-check was still incorrect
     *     }
     *
     *     // Example 3: CORRECT usage - atomic check
     *     if (lock.tryLock("resource1", 30000)) {     // true: acquired atomically (single add-if-absent attempt)
     *         try {
     *             // Lock successfully acquired
     *         } finally {
     *             lock.unlockQuietly("resource1");    // operational release failures are logged
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose lock status is to be checked (must not be null)
     * @return {@code true} if the lock is currently held, {@code false} otherwise
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client refuses the read because its operation queue is
     *         full or the calling thread is already interrupted on entry
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes, or containing a space,
     *         CR, LF, or NUL byte)
     * @throws RuntimeException if key conversion or the Memcached read fails
     * @see #tryLock(Object, long)
     * @see #tryLock(Object, Object, long)
     */
    public boolean isLocked(final K target) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return mc.containsKey(keyWhileOpen(target));
    }

    /**
     * Retrieves the value associated with a lock on the specified target.
     * If no lock exists (key not found), this method returns {@code null}.
     * If the lock stores an empty byte array (the default when using {@link #tryLock(Object, long)}),
     * that value-less marker is normalized to {@code null}, so a value-less lock reads the same as
     * no lock. The fallback Java serialization transcoder can also return {@code null} for
     * unreadable metadata. Use {@link #isLocked(Object)} to check presence without decoding it.
     *
     * <p>This method is useful for:
     * <ul>
     * <li>Identifying which client holds a lock</li>
     * <li>Storing lock metadata or state information</li>
     * <li>Inspecting the claimed holder for diagnostics (not enforcing ownership)</li>
     * <li>Debugging distributed locking issues</li>
     * </ul>
     *
     * <p><b>Typed-value caveats</b></p>
     * <ul>
     * <li>Ensure the type parameter {@code V} matches the stored value. Because of type erasure,
     * retrieving incompatible metadata can cause a {@link ClassCastException} at the call site.</li>
     * <li>The returned value represents a snapshot at the time of the call. The lock could
     * expire or be released immediately after retrieval.</li>
     * <li>Returns {@code null} if the lock doesn't exist or if it stores an empty byte array</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Example 1: Check who holds the lock
     *     String holder = lock.get("resource1");   // the stored value, or null if absent / value-less lock
     *     if (holder != null) {
     *         System.out.println("Lock held by: " + holder);            // reached when get() returned a non-null value
     *     } else {                                                      // null: no lock, or a value-less tryLock(target, liveTime)
     *         System.out.println("No lock exists or value is empty");   // reached when get() returned null
     *     }
     *
     *     // Example 2: Inspect the claimed holder for diagnostics (not as an ownership proof)
     *     String myId = "server-1"; // stable diagnostic identifier for this process
     *     if (lock.tryLock("resource2", myId, 60000)) {       // true: acquired, myId stored as the value
     *         try {
     *             String observedHolder = lock.get("resource2");
     *             System.out.println("Claimed holder: " + observedHolder);
     *             performOperation();
     *         } finally {
     *             // Do not perform a read-before-delete here: it is racy and can itself mask a work failure.
     *             lock.unlockQuietly("resource2");
     *         }
     *     }
     * }
     *
     * // Example 3: Retrieve structured metadata with a matching value type
     * try (MemcachedLock<String, Map<String, Object>> metaLock = new MemcachedLock<>("localhost:11211")) {
     *     Map<String, Object> lockInfo = metaLock.get("resource3"); // stored map, or null if absent
     *     if (lockInfo != null) {
     *         System.out.println("Locked by: " + lockInfo.get("host"));
     *         System.out.println("Thread: " + lockInfo.get("thread"));
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose associated lock value is to be retrieved (must not be null)
     * @return the value associated with the lock, or {@code null} for a missing lease,
     *         an empty byte array or metadata that the transcoder decodes as {@code null}
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client refuses the read because its operation queue is
     *         full or the calling thread is already interrupted on entry
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes, or containing a space,
     *         CR, LF, or NUL byte)
     * @throws RuntimeException if key conversion fails, or if the Memcached read or value decoding fails
     * @see #tryLock(Object, Object, long)
     * @see #isLocked(Object)
     */
    @MayReturnNull
    public V get(final K target) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final V value = mc.get(keyWhileOpen(target));
        return value instanceof final byte[] bytes && bytes.length == 0 ? null : value;
    }

    /**
     * Releases the lock on the specified target.
     * This method immediately removes the lock by deleting the key from Memcached,
     * making the target available for other clients to acquire. It's important to always unlock
     * in a finally block to ensure locks are released even if exceptions occur.
     *
     * <p><b>&#9888;&#65039; No ownership verification:</b> This implementation deletes the key
     * unconditionally. Any client can release any lock, including one held by a different client.
     * If your TTL is short relative to how long the critical section may take (due to GC pauses,
     * scheduling, network jitter), the original holder's lock can expire and be reacquired by a
     * second client before the first client's unlock call runs — at which point the first client
     * deletes the second client's lock and a third client may immediately acquire it. A safe
     * "delete-if-mine" requires an atomic compare-and-delete primitive (e.g., Redis Lua scripts,
     * or memcached's meta-protocol {@code md <key> C<cas>}), which the classic text protocol used
     * by the underlying SpyMemcached client does not provide.
     *
     * <p>Implementing ownership verification by reading {@link #get(Object)} and comparing before
     * calling {@code tryUnlock} is <b>also racy</b> (the lock can expire between the read and the
     * delete) and only narrows the window — it does not eliminate it.
     *
     * <p><b>Interruption:</b> like {@link java.util.concurrent.locks.Lock#unlock()}, the release is
     * attempted even if the calling thread's interrupt status is already set (for example, in the
     * {@code finally} block of a cancelled task). The status is cleared only for this call's Memcached
     * operation and is restored before the method returns or throws. An interrupt that arrives while
     * waiting for the server's response still ends that wait and is reported as a release failure
     * with the thread's interrupt status restored.
     *
     * <p>Best practices:
     * <ul>
     * <li>Release the lock in a finally block to ensure cleanup; in a finally block prefer
     *     {@link #unlockQuietly(Object)}, which logs and returns {@code false} on a communication
     *     error instead of throwing (a throwing {@code tryUnlock} in finally can mask the exception from
     *     the guarded code)</li>
     * <li>Do not rely on a read-before-delete ownership check for correctness; it remains racy</li>
     * <li>Don't assume tryUnlock() always succeeds - check the return value if needed</li>
     * <li>Be aware that locks can expire automatically, so tryUnlock() may return false</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Example 1: Inspect the explicit release result when no guarded exception can be masked.
     *     if (lock.tryLock("release-probe", 30000)) {
     *         boolean unlocked = lock.tryUnlock("release-probe"); // true: key deleted; false: already expired/removed
     *         if (!unlocked) {
     *             System.out.println("Lock may have already expired or been removed");   // reached when tryUnlock() returned false
     *         }
     *     }
     *
     *     // Example 2: In a failure-sensitive finally block, use the quiet counterpart.
     *     if (lock.tryLock("resource2", 60000)) {
     *         try {
     *             performOperation();
     *         } finally {
     *             lock.unlockQuietly("resource2");
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose lock is to be released (must not be null)
     * @return {@code true} if an entry was deleted from Memcached for this target (regardless of
     *         which client originally acquired the lock), {@code false} if no entry existed
     *         (e.g., the lock had already expired or was never acquired). Only a {@code NOT_FOUND} reply
     *         confirms absence. An unexpected reply raises an exception.
     * @throws IllegalStateException if this lock client has been closed or is being closed
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes, or containing a space,
     *         CR, LF, or NUL byte)
     * @throws RuntimeException if key conversion fails, or if the Memcached deletion fails
     * @see #unlockQuietly(Object)
     * @see #tryLock(Object, long)
     * @see #tryLock(Object, Object, long)
     */
    public boolean tryUnlock(final K target) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return release(keyWhileOpen(target), false);
    }

    /**
     * Releases the lock on the specified target without throwing when the Memcached operation fails.
     * This is the "quiet" counterpart of {@link #tryUnlock(Object)}, intended for use inside a
     * {@code finally} block: if releasing the lock fails because of a network or protocol error, this
     * method logs the failure at {@code WARN} level and returns {@code false} instead of throwing, so
     * a communication failure cannot mask an exception thrown by the guarded critical section.
     * Invalid arguments, an invalid derived key, or an exception thrown by {@code toKey} still
     * propagates; keep the target immutable and key derivation deterministic.
     *
     * <p>Like {@link #tryUnlock(Object)}, this method deletes the key unconditionally and performs
     * <b>no ownership verification</b> — see that method for the full discussion of the associated
     * race. The only behavioral difference is error handling: {@code tryUnlock} propagates a
     * communication failure as a {@link RuntimeException}, whereas this method swallows it and
     * returns {@code false}. A {@code null} target or a key rejected by the memcached client is
     * still rejected with {@link IllegalArgumentException} (exactly as in {@code tryUnlock}), because
     * those are deterministic programming errors rather than transient failures. With the intended
     * immutable target and deterministic {@code toKey} implementation, a key accepted by
     * {@code tryLock()} cannot become invalid at release time. As with {@code tryUnlock}, the release
     * is attempted even if the calling thread's interrupt status is already set, and that status is
     * preserved. If the release wait is interrupted, the method restores the interrupt status
     * and returns {@code false}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     if (lock.tryLock("resource1", 30000)) {                     // true: acquired
     *         try {
     *             performOperation();                                 // may throw; that exception must survive
     *         } finally {
     *             // Does not throw for a Memcached hiccup, so it cannot suppress the work exception.
     *             boolean released = lock.unlockQuietly("resource1");
     *             if (!released) {
     *                 // already absent, or the failed release was logged and the lease may expire later
     *                 System.out.println("Lock was not released by this call");
     *             }
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose lock is to be released (must not be null)
     * @return {@code true} if an entry was deleted from Memcached for this target; {@code false} if no
     *         entry existed (e.g., the lock had already expired or was never acquired) <i>or</i> if the
     *         release failed during the Memcached operation, including because this lock client has
     *         been closed (which is logged at {@code WARN})
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@code toKey}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes, or containing a space,
     *         CR, LF, or NUL byte). The key is validated eagerly, so this is
     *         thrown even when the lock client has already been closed - a deterministic programming
     *         error is never downgraded to the quiet {@code false}
     * @throws RuntimeException if {@link #toKey(Object)} or conversion of {@code target} to a string fails
     *         before the release attempt; only operational release failures are suppressed
     * @see #tryUnlock(Object)
     * @see #tryLock(Object, long)
     */
    public boolean unlockQuietly(final K target) throws IllegalArgumentException, RuntimeException {
        // Validate first so even a closed client reports a deterministic key error.
        return release(validatedKey(target), true);
    }

    private boolean release(final String key, final boolean quiet) {
        if (quiet && isClosed) {
            warn(null, () -> "Quiet Memcached lock release failed for key: " + key
                    + "; this MemcachedLock has been closed and the lock may remain held until its lease expires");
            return false;
        }

        try {
            final boolean released = removeEvenIfInterrupted(key);

            debug(() -> released ? "Released lock for key: " + key : "No lock to release for key: " + key);
            return released;
        } catch (final IllegalArgumentException e) {
            throw e;
        } catch (final Exception e) {
            // A non-Java client can propagate a checked failure despite remove's signature.
            // Quiet release in a finally block must preserve both the work failure and interruption.
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }

            if (quiet) {
                warn(e, () -> "Quiet Memcached lock release failed for key: " + key + "; returning false and the lock may remain held until its lease expires");
                return false;
            }

            // Propagate shutdown IllegalStateException unwrapped when close() raced with this call,
            // without misclassifying operational IllegalStateExceptions (e.g., queue full or unexpected reply).
            if (isShutdownFailure(e)) {
                throw (IllegalStateException) e;
            }

            warn(e, () -> "Memcached lock release failed for key: " + key + "; the lock may remain held until its lease expires");

            throw new RuntimeException("Failed to release lock for key: " + key, e);
        }
    }

    private static void debug(final Supplier<String> message) {
        boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            if (logger.isDebugEnabled()) {
                logger.debug(message.get());
            }
        } catch (final Exception diagnostic) {
            // The server already confirmed the lease outcome. Reporting a failure here can
            // leave the caller unaware that it owns a lock and must release it.
            interrupted |= diagnostic instanceof InterruptedException;
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void warn(final Exception failure, final Supplier<String> message) {
        boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            if (logger.isWarnEnabled()) {
                if (failure == null) {
                    logger.warn(message.get());
                } else {
                    logger.warn(message.get(), failure);
                }
            }
        } catch (final Exception diagnostic) {
            // A quiet release is often called from finally and must not mask a work failure.
            interrupted |= diagnostic instanceof InterruptedException;
            if (failure != null && diagnostic != failure) {
                // A shared client failure must not retain another appender exception on
                // every lease attempt, even when concurrent attempts see the same failure.
                synchronized (failure) {
                    if (failure.getSuppressed().length == 0) {
                        failure.addSuppressed(diagnostic);
                    }
                }
            }
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private boolean isShutdownFailure(final Exception e) {
        if (!isClosed || !(e instanceof IllegalStateException)) {
            return false;
        }
        // Match only the two lifecycle refusals emitted by SpyMemcached and its driver.
        // A serializer or queue diagnostic may itself mention a disconnected component.
        final String message = e.getMessage();
        return "This Memcached client has been disconnected".equals(message) || "Shutting down".equals(message);
    }

    private static boolean isPreDispatchFailure(final Exception e) {
        if (!(e instanceof IllegalStateException)) {
            return false;
        }
        if (e.getCause() instanceof InterruptedException) {
            return true;
        }
        final String message = e.getMessage();
        return message != null && (message.startsWith("Timed out waiting to add") || message.startsWith("Interrupted while waiting to add"));
    }

    /**
     * Converts a lock target to a Memcached key string.
     * This method can be overridden by subclasses to implement custom key
     * generation strategies, such as adding prefixes, namespaces, or applying
     * hashing algorithms for key normalization.
     *
     * <p>The default implementation uses {@link N#stringOf(Object)} to convert
     * the target to a string representation, prepending the configured {@code keyPrefix} when one was
     * supplied to {@link #MemcachedLock(String, String)} or {@link #MemcachedLock(String, String, long)}.
     * Subclasses may override this to:
     * <ul>
     * <li>Add namespace prefixes to avoid key collisions</li>
     * <li>Apply hashing to long or complex keys</li>
     * <li>Enforce key naming conventions</li>
     * <li>Sanitize keys to comply with Memcached key restrictions</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Example 1: Custom implementation with namespace prefix
     * class NamespacedLock<V> extends MemcachedLock<String, V> {
     *     private final String namespace;
     *
     *     public NamespacedLock(String serverUrl, String namespace) {
     *         super(serverUrl);
     *         this.namespace = namespace;
     *     }
     *
     *     @Override
     *     protected String toKey(String target) {
     *         return "lock:" + namespace + ":" + super.toKey(target);
     *     }
     * }
     *
     * // Usage
     * try (NamespacedLock<String> namespacedLock = new NamespacedLock<>("localhost:11211", "myapp")) {
     *     if (namespacedLock.tryLock("resource1", 30000)) { // Key: "lock:myapp:resource1"
     *         namespacedLock.unlockQuietly("resource1");
     *     }
     * }
     *
     * // Example 2: Custom implementation that hashes long keys to stay under the Memcached limit.
     * class HashedLock<K, V> extends MemcachedLock<K, V> {
     *     HashedLock(String serverUrl) {
     *         super(serverUrl);
     *     }
     *
     *     @Override
     *     protected String toKey(K target) {
     *         String key = super.toKey(target); // null-check inherited from the base class
     *         if (("lock:" + key).getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 250) {
     *             // getBytes replaces unpaired surrogates, so reject them before hashing hides them
     *             // from the lock's key validation and two targets share one lease.
     *             if (!java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(key)) {
     *                 throw new IllegalArgumentException("Lock key contains an unpaired surrogate");
     *             }
     *             // "lock-hash:" can never start a "lock:" key, so a short target such as
     *             // "hash:<uuid>" cannot map to the same key (and lease) as a hashed one.
     *             return "lock-hash:" + java.util.UUID.nameUUIDFromBytes(
     *                     key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
     *         }
     *         return "lock:" + key;
     *     }
     * }
     * }</pre>
     *
     * @param target the target object to be converted to a key string (must not be null)
     * @return the non-null string key to use in Memcached. The default implementation returns
     *         {@code N.stringOf(target)} (prepended with {@code keyPrefix} if configured) without
     *         truncation; overrides must return a non-null key accepted by spymemcached
     *         (non-empty, at most 250 UTF-8 bytes, and containing no space, CR, LF, or NUL byte).
     *         Keys must also contain no unpaired UTF-16 surrogates
     * @throws IllegalArgumentException if {@code target} is {@code null} or its string representation is {@code null}
     * @throws RuntimeException if converting {@code target} with {@link N#stringOf(Object)} fails
     */
    protected String toKey(final K target) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(target, cs.target);
        // Reject a null string representation here so super.toKey(target) honors its non-null contract
        // and neither built-in keyPrefix nor documented subclasses (e.g. "lock:" + super.toKey(target))
        // can silently turn a null toString() into "<prefix>null".
        final String targetKey = N.checkArgNotNull(N.stringOf(target), "The string representation of target must not be null");
        return Strings.isEmpty(keyPrefix) ? targetKey : keyPrefix + targetKey;
    }

    private String keyWhileOpen(final K target) {
        assertOpen();
        final String key = validatedKey(target);
        // Both the overridable mapping and the target's toString() can block or even call close().
        assertOpen();
        return key;
    }

    /**
     * Derives and validates the exact key that will be sent to the ASCII-protocol client. Keeping
     * this check in the lock layer gives every operation identical failure behavior, rejects a
     * buggy {@code toKey} override that returns {@code null}, and lets {@link #unlockQuietly(Object)}
     * distinguish deterministic key errors from operational release failures.
     *
     * @param target the non-null lock target whose key is derived via {@link #toKey(Object)}
     * @return the validated key returned by {@code toKey}
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key
     *         returned by {@code toKey} is {@code null} or is rejected by {@link SpyMemcached#checkKey(String)}
     *         (contains an unpaired UTF-16 surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space,
     *         CR, LF, or NUL byte)
     * @throws RuntimeException if {@link #toKey(Object)} or conversion of {@code target} to a string fails
     */
    private String validatedKey(final K target) throws IllegalArgumentException, RuntimeException {
        // Reject null even if a subclass would turn it into a valid key such as "lock:null".
        N.checkArgNotNull(target, cs.target);
        final String key = N.checkArgNotNull(toKey(target), "The key returned by toKey must not be null");
        SpyMemcached.checkKey(key);
        return key;
    }

    /**
     * Deletes the lock key, attempting the delete even if the calling thread's interrupt status is
     * already set; that status is restored before this method returns or throws.
     *
     * @param key the validated lock key
     * @return {@code true} if an entry was deleted, {@code false} if no entry existed
     * @throws IllegalStateException if the client has been disconnected or the delete cannot be enqueued
     * @throws IllegalArgumentException if the client rejects {@code key}
     * @throws RuntimeException if the delete fails, times out, or its response wait is interrupted
     */
    private boolean removeEvenIfInterrupted(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        // spymemcached waits interruptibly before enqueueing ANY operation (TCPMemcachedNodeImpl.addOp
        // awaits a latch), so on an already-interrupted thread - typically the finally block of a
        // cancelled task - the delete would never be sent and the lease would stay held until its TTL.
        // Release is cleanup, like Lock.unlock(): clear the status for this one call and restore it.
        // An interrupt that arrives during the response wait still ends that wait.
        final boolean interrupted = Thread.interrupted();

        try {
            return mc.remove(key);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Returns the underlying SpyMemcached client used by this lock.
     * This method provides direct access to the Memcached client for advanced
     * operations or diagnostics. Use with caution as direct manipulation of
     * the client could interfere with lock operations. Read lock metadata through
     * {@link #get(Object)}. A direct client read of a lease without metadata returns a
     * {@code byte[]} marker, which can cause a {@link ClassCastException} when the caller
     * expects another value type.
     *
     * <p>Common uses include:
     * <ul>
     * <li>Checking connection status</li>
     * <li>Performing bulk operations</li>
     * <li>Storing additional metadata alongside locks</li>
     * <li>Implementing custom caching logic independent of locking</li>
     * </ul>
     *
     * <p>Warning: Direct use of the client bypasses the lock abstraction. Be careful not to:
     * <ul>
     * <li>Call {@link SpyMemcached#disconnect()} directly. It bypasses this wrapper's closed-state
     *     publication; close the {@code MemcachedLock} instead</li>
     * <li>Delete lock keys using the client directly (use {@link #tryUnlock(Object)} instead)</li>
     * <li>Modify lock keys in ways that could break the locking protocol</li>
     * <li>Use {@code replace} to renew a lease. It cannot verify ownership and can overwrite
     *     a newer holder's lease</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211")) {
     *     // Example 1: Access the underlying client for custom operations
     *     SpyMemcached<String> client = lock.client();       // never null; the same instance on every call
     *     client.put("custom:key", "value", 60000);          // returns true on success (60000 ms -> 60 s TTL)
     *
     *     // Example 2: Store metadata alongside lock
     *     String metadata = client.get("custom:key");        // returns "value" (or null if absent/expired)
     *     System.out.println("Metadata: " + metadata);       // prints: value
     *
     *     // Example 3: Perform bulk operations
     *     Map<String, String> data = new HashMap<>();
     *     data.put("data:key1", "value1");                   // seed local data map
     *     data.put("data:key2", "value2");                   // seed local data map
     *     // Note: Use different key prefix to avoid conflicts with lock keys
     *     for (Map.Entry<String, String> entry : data.entrySet()) {
     *         client.put(entry.getKey(), entry.getValue(), 300000); // 300000 ms -> 300 s TTL
     *     }
     * }
     * }</pre>
     *
     * @return the SpyMemcached client instance (never {@code null})
     */
    @SuppressFBWarnings("EI_EXPOSE_REP")
    public SpyMemcached<V> client() {
        return mc;
    }

    /**
     * Returns {@code true} if {@link #close()} or {@link #close(long)} has been invoked on this
     * lock instance.
     *
     * <p>Note that calling {@link SpyMemcached#disconnect()} directly on {@link #client()} bypasses
     * this wrapper's closed-state publication; inspect {@link SpyMemcached#isDisconnected()} if
     * the underlying client may have been disconnected directly.
     *
     * @return {@code true} if this lock instance has been closed or is being closed, {@code false} otherwise
     */
    public boolean isClosed() {
        return isClosed;
    }

    /**
     * Closes the underlying Memcached client immediately and releases all associated resources.
     * This method calls {@link SpyMemcached#disconnect()} to shut down the underlying client
     * and close network connections. After calling this method, the {@code MemcachedLock} instance
     * cannot be used anymore. This method is thread-safe (serialized on an internal private lock
     * rather than {@code this}) and idempotent: it marks the instance closed before invoking
     * {@code disconnect()}, and later calls are no-ops even if that first disconnect attempt threw.
     *
     * <p><b>&#9888;&#65039; Outstanding leases survive close:</b>
     * <ul>
     * <li>Closing the lock does NOT automatically release any held locks</li>
     * <li>Absent eviction, restart, failover, or a global flush, leases remain until they expire
     *     or are explicitly unlocked</li>
     * <li>Always unlock resources before closing the lock instance</li>
     * <li>The client shuts down immediately, without waiting for operations in flight on other threads:
     *     a release that has not completed when {@code close()} runs may never reach the server, leaving
     *     that lease held until it expires; use {@link #close(long)} to wait for in-flight operations to drain</li>
     * <li>After close(), acquisition/status/value/release operations throw
     *     {@link IllegalStateException}; {@link #unlockQuietly(Object)} returns {@code false}</li>
     * </ul>
     *
     * <p>It's strongly recommended to use this class with try-with-resources to ensure proper cleanup.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Example 1: Recommended pattern with try-with-resources
     * try (MemcachedLock<String, String> autoLock = new MemcachedLock<>("localhost:11211")) {
     *     if (autoLock.tryLock("resource", 30000)) {
     *         try {
     *             // Critical section
     *             performOperation();                // your exclusive work runs here
     *         } finally {
     *             autoLock.unlockQuietly("resource"); // logs operational release failures
     *         }
     *     }
     * } // close() runs automatically: disconnects the client; does NOT release any still-held locks
     *
     * // Example 2: Manual close (not recommended)
     * MemcachedLock<String, String> manualLock = new MemcachedLock<>("localhost:11211");
     * try {
     *     if (manualLock.tryLock("resource", 30000)) {
     *         try {
     *             performOperation();                // your exclusive work runs here
     *         } finally {
     *             manualLock.unlockQuietly("resource");
     *         }
     *     }
     * } finally {
     *     manualLock.close();   // idempotent: disconnects the client; safe to call more than once
     * }
     *
     * // Example 3: Multiple locks with single client
     * try (MemcachedLock<String, String> multiLock = new MemcachedLock<>("localhost:11211")) {
     *     boolean lock1 = false;
     *     boolean lock2 = false;
     *
     *     try {
     *         // Acquire inside the try so a failure acquiring the second lock still releases the first.
     *         lock1 = multiLock.tryLock("resource1", 30000);
     *         lock2 = lock1 && multiLock.tryLock("resource2", 30000);
     *
     *         if (lock2) {
     *             // Both locks acquired
     *             performOperation();                      // your exclusive work runs here
     *         }
     *     } finally {
     *         if (lock2) multiLock.unlockQuietly("resource2");
     *         if (lock1) multiLock.unlockQuietly("resource1");
     *     }
     * } // close() runs automatically here
     * }</pre>
     *
     * @throws RuntimeException if shutting down the underlying client fails
     * @see #close(long)
     */
    @Override
    public void close() throws RuntimeException {
        synchronized (closeLock) {
            if (isClosed) {
                return;
            }

            // Publish closure before shutting down the underlying client. This prevents a new lock
            // operation from entering a client whose IO threads/pools are concurrently being torn down.
            isClosed = true;
            mc.disconnect();
        }
    }

    /**
     * Closes the underlying Memcached client gracefully, waiting up to {@code timeout} milliseconds
     * for in-flight Memcached operations (such as pending lock releases) to complete before tearing
     * down connections.
     *
     * <p>Like {@link #close()}, this method publishes the closed state before invoking
     * {@link SpyMemcached#disconnect(long)}, is serialized on an internal private lock, and is
     * idempotent for non-negative timeouts. Argument validation runs unconditionally, so a negative
     * {@code timeout} is rejected with {@link IllegalArgumentException} even if this lock has
     * already been closed.
     *
     * @param timeout the maximum time in milliseconds to wait for queued operations to finish;
     *                must be non-negative ({@code 0} disconnects immediately)
     * @throws IllegalArgumentException if {@code timeout} is negative
     * @throws RuntimeException if shutting down the underlying client fails
     * @see #close()
     * @see SpyMemcached#disconnect(long)
     */
    public void close(final long timeout) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNegative(timeout, cs.timeout);

        synchronized (closeLock) {
            if (isClosed) {
                return;
            }

            isClosed = true;
            mc.disconnect(timeout);
        }
    }

    /**
     * Checks that the lock client has not begun closing.
     *
     * @throws IllegalStateException if this lock client has been closed or is being closed
     */
    private void assertOpen() throws IllegalStateException {
        if (isClosed) {
            throw new IllegalStateException("This MemcachedLock has been closed");
        }
    }
}
