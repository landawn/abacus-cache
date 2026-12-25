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
import com.landawn.abacus.cache.DistributedCacheClient;
import com.landawn.abacus.cache.SpyMemcached;
import com.landawn.abacus.cache.cs;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

import net.spy.memcached.FailureMode;

/**
 * Coordinates work across processes with an expiring Memcached lease. Each acquisition
 * submits one atomic {@code add} without polling. While the key remains on the same server,
 * other attempts to add it fail. Use this best-effort coordination for work that can safely
 * overlap, such as refreshing a cached report.
 *
 * <p>Only enter the guarded code and attempt release when {@link #tryLock(Object, long)}
 * returns {@code true}. If the server reply is lost, the lease may have been acquired.
 * Skip the work and let any such lease expire. A blind release can delete another holder's key.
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
 * <p><b>Lease safety.</b> The classic Memcached text protocol used by {@link SpyMemcached}
 * provides no atomic compare-and-delete operation. If a holder pauses past the lease's
 * time to live (TTL), {@link #tryUnlock(Object)} can delete a newer lease on the same key.
 * Eviction, restart, failover or a global flush can remove the key early. Memcached also
 * checks expiry with one-second resolution. Allow for a lease ending up to about a second
 * before its rounded-up TTL elapses.
 *
 * <p>The client keeps lease operations on the target's primary server during a disconnect.
 * All participants must use the same server list in the same order and the same key mapping.
 * Changing either while leases are outstanding can create two independent leases for the same
 * target. If overlapping work could corrupt data, use a coordination service with fencing
 * tokens and atomic conditional release.
 *
 * <p><b>No ownership-safe renewal.</b> This class intentionally has no lease-renewal method. Calling
 * {@link SpyMemcached#replace(String, Object, long)} through {@link #client()} cannot atomically prove that
 * the lease still belongs to the caller. After expiry and reacquisition it could overwrite another
 * holder's lease. Choose a TTL that covers the critical section, or use a lock service with atomic
 * token-checked renewal and fencing.
 *
 * <p>For example, share one client across a batch of refreshes. Each successful acquisition
 * has its own release attempt. The client closes after the whole batch.
 * <pre>{@code
 * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
 *     for (String report : reportIds) {
 *         if (!lock.tryLock(report, "server-1", 30_000L)) {
 *             continue; // No lease acquired for this report.
 *         }
 *         try {
 *             refreshReport(report); // Keep the work well within the 30-second lease.
 *         } finally {
 *             lock.unlockQuietly(report); // A lost delete reply must not mask a refresh failure.
 *         }
 *     }
 * }
 * }</pre>
 *
 * <p><b>Lifecycle &amp; resource management:</b> Each {@code MemcachedLock} owns an underlying
 * {@link SpyMemcached} client with a dedicated non-daemon network I/O thread and open TCP sockets.
 * Share a long-lived instance across threads. At shutdown, stop accepting work, let active
 * users finish their release attempts, then call {@link #close()} or {@link #close(long)}.
 * Closing the client leaves outstanding lease keys in Memcached. An open client's I/O
 * thread can keep the JVM running after application threads finish.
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
 * transient release failures. Key derivation preserves a pending interrupt, including
 * when a custom mapping fails, and restores the interrupt status if the mapping throws
 * an undeclared {@link InterruptedException}. All derived keys must contain well-formed UTF-16. Unpaired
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
     *     // These clients use different server lists and coordinate independent groups of leases.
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
        this(serverUrl, null, DistributedCacheClient.DEFAULT_TIMEOUT, false);
    }

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) with a
     * custom per-operation timeout and no key prefix.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", 3000L)) {
     *     if (lock.tryLock("report", 30_000L)) { // 3-second response wait, 30-second lease
     *         lock.unlockQuietly("report");      // Release the probe only after a successful add.
     *     }
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param timeout the positive response timeout in milliseconds for Memcached commands.
     *                Queue admission can take additional time. Each lease has its own TTL.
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
     *     if (lock.tryLock("order-42", 30_000L)) { // stored under Memcached key "lock:orders:order-42"
     *         lock.unlockQuietly("order-42");      // Pass the original target. The prefix is applied again.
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
        this(serverUrl, keyPrefix, DistributedCacheClient.DEFAULT_TIMEOUT, true);
    }

    /**
     * Creates a new MemcachedLock instance backed by the specified Memcached server(s) with both a
     * namespace {@code keyPrefix} and a custom per-operation {@code timeout}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:orders:", 3000L)) {
     *     if (lock.tryLock("order-42", 30_000L)) { // 30-second lease on "lock:orders:order-42"
     *         lock.unlockQuietly("order-42");      // The 3-second response timeout also applies to release.
     *     }
     * }
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param keyPrefix non-empty namespace prefix prepended by {@link #toKey(Object)}; must be a
     *                  valid Memcached key fragment accepted by {@link SpyMemcached#checkKey(String)}
     * @param timeout the positive response timeout in milliseconds for Memcached commands.
     *                Queue admission can take additional time. Each lease has its own TTL.
     * @throws IllegalArgumentException if {@code serverUrl} is invalid as described by
     *         {@link #MemcachedLock(String)}, if {@code keyPrefix} is invalid as described by
     *         {@link #MemcachedLock(String, String)}, or if {@code timeout} is not positive
     * @throws UncheckedIOException if creating the local client selector or sockets fails
     */
    public MemcachedLock(final String serverUrl, final String keyPrefix, final long timeout) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, keyPrefix, timeout, true);
    }

    private MemcachedLock(final String serverUrl, final String keyPrefix, final long timeout, final boolean requireKeyPrefix) {
        CommonUtil.checkArgNotBlank(serverUrl, cs.serverUrl);
        if (requireKeyPrefix) {
            CommonUtil.checkArgNotNull(keyPrefix, cs.keyPrefix);
            SpyMemcached.checkKey(keyPrefix);
        }
        CommonUtil.checkArgPositive(timeout, cs.timeout);

        // The default Redistribute policy could send an add to another server where this
        // lease is absent, even while the primary is just finishing its initial connection.
        mc = new SpyMemcached<>(serverUrl, timeout, FailureMode.Retry);
        this.keyPrefix = keyPrefix;
    }

    /**
     * Attempts to acquire a lease without metadata. The client stores an empty byte array
     * with the requested expiration so the lease can expire even if the holder crashes.
     *
     * <p>This method submits one atomic add and never polls for the lease. It blocks the
     * calling thread for the Memcached round-trip, which may include reconnecting to the primary.
     * The response wait is bounded by the client's operation timeout (one second by default),
     * and enqueueing the command can additionally block, for up to spymemcached's
     * 10-second default queue block time, while the client's operation queue is full.
     * On an already-interrupted thread, spymemcached refuses the command before sending it.
     * This method throws a {@code RuntimeException} and preserves the interrupt status.
     *
     * <p>Important considerations:
     * <ul>
     * <li>While the key is present, even the same client receives {@code false} for another attempt.</li>
     * <li>Choose a TTL that covers the wait for the acquisition reply, the work and the release.</li>
     * <li>Put the {@code finally} block inside the successful acquisition branch. If acquisition
     *     fails or throws, do not delete the key.</li>
     * <li><b>Memcached TTL upper bound:</b> Memcached treats any TTL greater than 30 days
     *     (2,592,000 seconds = 2,592,000,000 ms) as an <em>absolute Unix timestamp</em>.
     *     The underlying {@link SpyMemcached} adapter converts longer relative {@code liveTime}
     *     values to absolute expiration timestamps before sending them to Memcached; clock skew
     *     between the client and server then directly shifts the effective expiration time.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     if (lock.tryLock("inventory", 30_000L)) {
     *         try {
     *             refreshInventory(); // Only runs after the server confirms the add.
     *         } finally {
     *             lock.unlockQuietly("inventory"); // Operational failures leave the work exception intact.
     *         }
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
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client has been disconnected
     * @throws IllegalArgumentException if {@code target} is {@code null}; if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client — empty, longer than 250 bytes (UTF-8), or containing a
     *         space, CR, LF, or NUL byte (the default {@link #toKey(Object)} uses the target's string form verbatim,
     *         so composite targets whose string representation is JSON-like (maps, beans) typically need a
     *         sanitizing {@link #toKey(Object)} override); or if {@code liveTime} is not positive or cannot be
     *         represented by Memcached's expiration field
     * @throws RuntimeException if key conversion fails or the Memcached operation fails. Memcached
     *         failures are wrapped in a {@code RuntimeException} whose cause is the exception raised
     *         by the underlying client. A lost reply leaves it unclear whether the server accepted
     *         the {@code add}. Skip the protected work and allow any acquired lease to expire. An
     *         unconditional release could delete another holder's lease.
     * @see #tryLock(Object, Object, long)
     * @see #tryUnlock(Object)
     */
    public boolean tryLock(final K target, final long liveTime) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return tryLock(target, null, liveTime);
    }

    /**
     * Attempts to acquire a lease and store diagnostic metadata in the same atomic {@code add}.
     * The timeout, expiration and interruption rules of {@link #tryLock(Object, long)} apply.
     * The client encodes the value before it sends the command.
     *
     * <p>Use {@link #get(Object)} to inspect metadata such as a host name or job identifier.
     * The lease may already have expired or changed hands by the time the read returns.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     if (lock.tryLock("inventory", "server-1", 60_000L)) {
     *         try {
     *             refreshInventory(); // The lease stores "server-1" for diagnostics.
     *         } finally {
     *             lock.unlockQuietly("inventory"); // Release does not compare the stored value.
     *         }
     *     } else {
     *         String observed = lock.get("inventory"); // A separate read can already return null.
     *         System.out.println("Observed metadata: " + observed); // No release after a failed add.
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
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client has been disconnected
     * @throws IllegalArgumentException if {@code target} is {@code null}; if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client — empty, longer than 250 bytes (UTF-8), or containing a
     *         space, CR, LF, or NUL byte (the default {@link #toKey(Object)} uses the target's string form verbatim,
     *         so composite targets whose string representation is JSON-like (maps, beans) typically need a
     *         sanitizing {@link #toKey(Object)} override); if {@code liveTime} is not positive or cannot be
     *         represented by Memcached's expiration field; or if the client's transcoder rejects
     *         {@code value} before anything is sent (for example, spymemcached's default transcoder
     *         rejects a non-{@code Serializable} value, and either transcoder rejects an encoded form
     *         larger than its maximum size), in which case no lock was acquired
     * @throws RuntimeException if key conversion fails; if the client's transcoder fails to serialize
     *         {@code value} for another reason (for example, a {@code KryoException} for a cycle through
     *         object fields), in which case nothing was sent and no lock was acquired; or if the Memcached
     *         operation fails. Transcoder and Memcached failures are wrapped in a {@code RuntimeException}
     *         whose cause is the exception raised by the underlying client. A lost reply leaves it
     *         unclear whether the server accepted the {@code add}. Skip the protected work and
     *         allow any acquired lease to expire. Even a matching metadata snapshot cannot make
     *         a subsequent unconditional release safe.
     * @throws StackOverflowError if the bundled Kryo transcoder attempts to serialize a cyclic collection, map, or object array in {@code value}
     * @see #tryLock(Object, long)
     * @see #get(Object)
     * @see #tryUnlock(Object)
     */
    @SuppressWarnings("unchecked")
    public boolean tryLock(final K target, final V value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertOpen();
        CommonUtil.checkArgNotNull(target, cs.target);
        CommonUtil.checkArgPositive(liveTime, cs.liveTime);
        final String key = validatedKey(target);
        assertOpen();

        final V lockValue = value == null ? (V) CommonUtil.EMPTY_BYTE_ARRAY : value;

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
     * <p>Use this snapshot for diagnostics. A lease can expire or another client can acquire
     * one immediately after the check. Call {@link #tryLock(Object, long)} directly to compete
     * for a lease, even if this method just returned {@code false}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     boolean present = lock.isLocked("inventory");         // Includes a lease without metadata.
     *     System.out.println("Lease key observed: " + present); // A failed read throws before this line.
     * }
     * }</pre>
     *
     * @param target the target resource whose lock status is to be checked (must not be null)
     * @return {@code true} if the server found the key, {@code false} if it reported a miss
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client has been disconnected, refuses the read because its
     *         operation queue remains full or the calling thread is interrupted before or while waiting
     *         for queue space, or rejects an inconsistent server response
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes (UTF-8), or containing a space,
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
     * <p>The returned metadata is a snapshot. Even a matching holder ID does not establish
     * ownership for a later delete. Use a value type {@code V} compatible with the stored
     * metadata. An incompatible type can cause a {@link ClassCastException} at the call site.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     String observed = lock.get("inventory");
     *     if (observed != null) {
     *         System.out.println("Observed host: " + observed); // The lease may already have changed hands.
     *     } else {
     *         System.out.println("No host metadata available"); // The lease can still be present.
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose associated lock value is to be retrieved (must not be null)
     * @return the value associated with the lock, or {@code null} for a missing lease,
     *         an empty byte array or metadata that the transcoder decodes as {@code null}
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client has been disconnected, refuses the read because its
     *         operation queue remains full or the calling thread is interrupted before or while waiting
     *         for queue space, rejects an inconsistent server response, or rejects a stored payload
     *         whose decoder threw {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes (UTF-8), or containing a space,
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
     * Attempts to release a lease by deleting the target's key. The delete is unconditional.
     * Only attempt it after a confirmed acquisition and while the lease is expected to be valid.
     * If the original lease has expired or been evicted, this call can delete a new holder's key.
     * Even comparing the metadata from {@link #get(Object)} before deleting is racy because the
     * key can change between the two commands.
     *
     * <p>A timeout or lost reply can leave the outcome unknown. The server may already have
     * deleted the key and accepted a new lease. Retrying the delete can remove that newer lease.
     * A delete that was sent before the timeout can also take effect after this method throws.
     *
     * <p><b>Interruption:</b> like {@link java.util.concurrent.locks.Lock#unlock()}, the release is
     * attempted even if the calling thread's interrupt status is already set (for example, in the
     * {@code finally} block of a cancelled task). The status is cleared only for this call's Memcached
     * operation and is restored before the method returns or throws. An interrupt that arrives during
     * that operation still ends it, possibly before the delete is sent, and is reported as a release
     * failure with the thread's interrupt status restored. The key can then remain until its TTL.
     *
     * <p>Use {@link #unlockQuietly(Object)} in a {@code finally} block when a communication
     * failure during release could mask an exception from the guarded work.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:probe:")) {
     *     if (lock.tryLock("availability", 30_000L)) {
     *         boolean deleted = lock.tryUnlock("availability"); // A communication failure throws.
     *         if (!deleted) {
     *             System.out.println("Lease key was absent"); // The server replied NOT_FOUND.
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
     * @throws IllegalStateException if this lock client has been closed or is being closed, or if the
     *         underlying {@link SpyMemcached} client has been disconnected
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes (UTF-8), or containing a space,
     *         CR, LF, or NUL byte)
     * @throws RuntimeException if key conversion fails, or if the Memcached deletion fails. Memcached
     *         failures are wrapped in a {@code RuntimeException} whose cause is the exception raised
     *         by the underlying client.
     * @see #unlockQuietly(Object)
     * @see #tryLock(Object, long)
     * @see #tryLock(Object, Object, long)
     */
    public boolean tryUnlock(final K target) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return release(keyWhileOpen(target), false);
    }

    /**
     * Attempts the same unconditional delete as {@link #tryUnlock(Object)}. On a communication
     * or protocol failure, this method logs at {@code WARN} when enabled and returns {@code false}.
     * An exception from the guarded work can then propagate through a {@code finally} block.
     *
     * <p>A {@code false} result can mean the key was already absent, the client had closed,
     * or the delete could not be confirmed. A lost reply can follow a successful delete.
     * Do not retry the delete because another holder may already have acquired the key.
     *
     * <p>Key validation runs even after close. Invalid targets, invalid keys and failures in
     * {@link #toKey(Object)} still throw. Keep the target immutable and key derivation
     * deterministic. A pending interrupt is preserved while allowing a release attempt.
     * An interruption while the delete is being queued or awaiting its response restores the
     * interrupt status and returns {@code false}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     if (lock.tryLock("inventory", 30_000L)) {
     *         try {
     *             refreshInventory(); // If this throws, a lost delete reply cannot mask the exception.
     *         } finally {
     *             if (!lock.unlockQuietly("inventory")) {
     *                 System.out.println("Deletion unconfirmed"); // Record the outcome without another delete.
     *             }
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param target the target resource whose lock is to be released (must not be null)
     * @return {@code true} if the server confirmed deletion, {@code false} for an absent key,
     *         a closed client or an unconfirmed delete
     * @throws IllegalArgumentException if {@code target} is {@code null}, or if the key derived from
     *         {@code target} (via {@link #toKey(Object)}) is {@code null}, contains an unpaired UTF-16 surrogate, or
     *         is rejected by the memcached client (empty, longer than 250 bytes (UTF-8), or containing a space,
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
        // Also recognize direct disconnection via client().disconnect(): isLocked() and get()
        // propagate that IllegalStateException unwrapped, and tryLock() must not log an
        // indeterminate-acquisition warning when the client rejected the call before dispatch.
        if ((!isClosed && !mc.isDisconnected()) || !(e instanceof IllegalStateException)) {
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
     * Targets with the same text share one lease. The text can be less precise than the target.
     * For example, it keeps only the whole seconds of a {@link java.util.Date}. Choose a stable
     * identifier and keep it unchanged through release. A changed target can cause the delete
     * to address a different lease.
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
        CommonUtil.checkArgNotNull(target, cs.target);
        // Reject a null string representation here so super.toKey(target) honors its non-null contract
        // and neither built-in keyPrefix nor documented subclasses (e.g. "lock:" + super.toKey(target))
        // can silently turn a null toString() into "<prefix>null".
        final String targetKey = CommonUtil.checkArgNotNull(CommonUtil.stringOf(target), "The string representation of target must not be null");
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
        CommonUtil.checkArgNotNull(target, cs.target);
        // An override or the target's toString() may consume a pending interrupt before
        // removeEvenIfInterrupted can save it or an acquisition can observe it.
        final Thread caller = Thread.currentThread();
        boolean interrupted = caller.isInterrupted();
        try {
            final String key = CommonUtil.checkArgNotNull(toKey(target), "The key returned by toKey must not be null");
            SpyMemcached.checkKey(key);
            return key;
        } catch (final Throwable failure) {
            // An override written in another JVM language can throw an undeclared InterruptedException,
            // which normally clears the flag. Restore it, as for a client that throws one.
            interrupted |= failure instanceof InterruptedException;
            throw failure;
        } finally {
            if (interrupted && !caller.isInterrupted()) {
                caller.interrupt();
            }
        }
    }

    /**
     * Deletes the lock key, attempting the delete even if the calling thread's interrupt status is
     * already set; that status is restored before this method returns or throws.
     *
     * @param key the validated lock key
     * @return {@code true} if an entry was deleted, {@code false} if no entry existed
     * @throws IllegalStateException if the client has been disconnected or the delete cannot be enqueued
     * @throws IllegalArgumentException if the client rejects {@code key}
     * @throws RuntimeException if the delete fails, times out, or is interrupted
     */
    private boolean removeEvenIfInterrupted(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        // spymemcached waits interruptibly before enqueueing ANY operation (TCPMemcachedNodeImpl.addOp
        // awaits a latch), so on an already-interrupted thread - typically the finally block of a
        // cancelled task - the delete would never be sent and the lease would stay held until its TTL.
        // Release is cleanup, like Lock.unlock(): clear the status for this one call and restore it.
        // An interrupt that arrives during the call still ends the enqueue or response wait.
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
     * Returns the client owned by this lock. Its keys are raw Memcached keys. Calls on the
     * client bypass {@link #toKey(Object)} and any configured lock prefix. Read lease metadata
     * through {@link #get(Object)} so the empty {@code byte[]} marker becomes {@code null}.
     * Assigning the raw marker to another value type can cause a {@link ClassCastException}.
     *
     * <p>Keep direct writes outside the lease namespace. Replacing a lease cannot verify
     * ownership and can overwrite a newer lease. Close the {@code MemcachedLock} itself.
     * Directly disconnecting the client leaves {@link #isClosed()} unchanged.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:")) {
     *     SpyMemcached<String> client = lock.client();
     *     String servers = client.serverUrl();          // The configured addresses, even if a server is unavailable.
     *     String cached = client.get("data:inventory"); // Reads "data:inventory" without the lease prefix.
     * }                                                 // The lock disconnects its client here.
     * }</pre>
     *
     * @return the same non-null client on every call, including after shutdown
     */
    @SuppressFBWarnings("EI_EXPOSE_REP")
    public SpyMemcached<V> client() {
        return mc;
    }

    /**
     * Reports whether this wrapper has begun closing. The flag becomes {@code true} before
     * the client disconnects and stays set even if disconnection fails. A negative timeout
     * passed to {@link #close(long)} is rejected before the flag changes.
     *
     * <p>Note that calling {@link SpyMemcached#disconnect()} directly on {@link #client()} bypasses
     * this wrapper's closed-state publication; inspect {@link SpyMemcached#isDisconnected()} if
     * the underlying client may have been disconnected directly.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * lock.close();      // disconnects this wrapper's client
     * lock.isClosed();   // returns true regardless of any lease remaining on the server
     * }</pre>
     *
     * @return {@code true} if this lock instance has been closed or is being closed, {@code false} otherwise
     */
    public boolean isClosed() {
        return isClosed;
    }

    /**
     * Disconnects the client without waiting for pending operations to complete. Closing
     * sends no lease deletes. A release racing with shutdown may never reach the server.
     * For a shared instance, stop accepting work and wait for active users to finish their
     * release attempts before closing. {@link #close(long)} offers a best-effort wait for
     * previously queued operations.
     *
     * <p>Both close methods synchronize on the same private lock. The first marks this instance
     * closed before disconnecting the client. Later valid calls have no effect, even if
     * disconnection failed. New acquisition, read and {@link #tryUnlock(Object)} calls throw
     * {@link IllegalStateException}. For a valid target and key, {@link #unlockQuietly(Object)}
     * returns {@code false} without contacting the client.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * MemcachedLock<String, String> lock = new MemcachedLock<>("localhost:11211", "lock:refresh:");
     * try (lock) {
     *     if (lock.tryLock("inventory", 30_000L)) {
     *         try {
     *             refreshInventory(); // May throw before the refresh finishes.
     *         } finally {
     *             lock.unlockQuietly("inventory"); // Attempt release while the client is still open.
     *         }
     *     }
     * } // Closes the client even if acquisition or refresh throws.
     * boolean closed = lock.isClosed(); // true on normal completion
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
     * Closes the underlying Memcached client with an optional wait for queued operations.
     * With a positive timeout the client queues a no-op command on each server and waits up
     * to {@code timeout} milliseconds for those replies. Queue admission, synchronization and
     * resource teardown add time outside this bound. A release racing with close can be queued
     * after the no-op and abandoned during shutdown. Closing the client never releases a lease.
     *
     * <p>The response wait can expire without an exception. A normal return does not confirm
     * that a pending delete succeeded. As with {@link #close()}, the client remains closed if
     * shutdown fails. The caller retains a pending interrupt. Each call validates its timeout,
     * even after this lock has closed.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Release leases before shutting down the client.
     * lock.close(2_000);   // waits up to two seconds for no-op replies
     * lock.isClosed();     // returns true even if the response wait expired
     * }</pre>
     *
     * @param timeout the non-negative response wait in milliseconds. Zero skips the no-op
     *                commands and their response wait.
     * @throws IllegalArgumentException if {@code timeout} is negative
     * @throws RuntimeException if the client cannot enqueue a no-op, the response wait is
     *         interrupted or shutdown otherwise fails
     * @see #close()
     * @see SpyMemcached#disconnect(long)
     */
    public void close(final long timeout) throws IllegalArgumentException, RuntimeException {
        CommonUtil.checkArgNotNegative(timeout, cs.timeout);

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
