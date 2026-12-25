/*
 * Copyright (c) 2025, Haiyang Li.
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

package com.landawn.abacus.cache;

import com.landawn.abacus.annotation.MayReturnNull;

/**
 * Stores serialized values that an off-heap cache spills or explicitly routes to disk.
 * Implementations may use memory-mapped files, embedded databases, or custom file formats.
 *
 * <p>The owning cache keeps its key index, value types, and expiration metadata in JVM memory.
 * Persistent store bytes alone do not restore cache entries after a restart, and normal cache
 * shutdown removes its tracked entries before closing the store. Give each cache an exclusive
 * store or a separate key namespace; another cache or a direct store write under the same key
 * can invalidate the owning cache's metadata.
 *
 * <p>The cache may pass different but equal key instances to {@code put}, {@code get},
 * and {@code remove}. A store must address the same record for equal keys and distinguish
 * unequal keys even when their hash codes collide. If keys are encoded as strings or bytes,
 * their encoding must preserve this equality relation.
 *
 * <p>
 * Implementation considerations:
 * <ul>
 * <li>Thread safety - implementations must handle concurrent operations safely.</li>
 * <li>Persistence - durability across JVM restarts is not required by the owning cache, which
 *     cannot rebuild its entries from store bytes after a restart (see above).</li>
 * <li>Performance - optimize for cache access patterns (frequent reads).</li>
 * <li>Resource management - handle file handles and disk space efficiently.</li>
 * <li>Error handling - {@link #get(Object) get} may return {@code null}, and
 *     {@link #remove(Object) remove} may return {@code false}, only for a confirmed absent key.
 *     Operational read/removal failures must throw an unchecked exception so a read failure is not
 *     treated as a miss and a cleanup failure remains visible (the cache logs removal failures).
 *     {@link #put(Object, byte[]) put} may return {@code false} for an ordinary, failure-atomic
 *     write rejection.</li>
 * <li>Interruption - if a store implemented in another JVM language throws an undeclared
 *     {@link InterruptedException} from {@code get}, {@code put}, or {@code close}, the owning cache
 *     restores the caller's interrupt status and propagates the original exception (attaching it as
 *     suppressed if an earlier {@code close} step already failed). An undeclared
 *     {@link InterruptedException} from {@code remove} also restores the interrupt status while
 *     following the normal removal-failure logging behavior.</li>
 * <li>Argument validation - the cache always passes non-null, already-validated keys and values, so
 *     implementations need not null-check arguments; behavior on a {@code null} key or value is left
 *     to the implementation.</li>
 * <li>No callbacks into the cache - the owning cache calls these methods while holding its own
 *     internal locks. While open it holds a lifecycle read lock around all store calls, the key's
 *     map-bin lock around writes and removals, a shared entry read hold while reading a live disk
 *     entry's bytes (allowing concurrent reads of the same key), and an exclusive entry write hold
 *     while replacing or removing them. It holds the exclusive lifecycle write lock during
 *     shutdown. An implementation must not call back into that cache (in
 *     particular, calling {@code cache.close()} synchronously fails with
 *     {@link IllegalStateException}, except from the calls the cache's own {@code close()} makes,
 *     where it returns at once). A slow {@code put} or {@code remove} also delays concurrent
 *     writes to the same key and to other keys that share its internal map bin. It delays reads of
 *     the same key when it overwrites or removes the bytes of an existing disk-backed entry
 *     (the read waits for that entry's exclusive write hold), or when the read finds the key's previous
 *     entry expired (retiring it waits for the map-bin lock). Otherwise, while a {@code put} spills a
 *     value for a key that has no disk-backed entry yet, reads still see the previous in-memory value,
 *     or the key's absence. A slow {@code get} delays concurrent writes and removals of the same key (and,
 *     while they wait, other keys sharing their map bin), and every store call delays {@code close()}.</li>
 * </ul>
 *
 * <p>The example keeps its file index in memory. Reuse the same instance for writes, reads
 * and removals. Opening the directory again creates an empty index. A production file store
 * should also arrange cleanup of files left by crashes or failed deletions.
 * <pre>{@code
 * public class FileBasedOffHeapStore<K> implements OffHeapStore<K> {
 *     private final Path storageDir;
 *     private final ConcurrentHashMap<K, Path> keyToFile = new ConcurrentHashMap<>();
 *     private final Object[] keyStripes = new Object[64];
 *
 *     public FileBasedOffHeapStore(Path storageDir) throws IOException {
 *         this.storageDir = storageDir;
 *         Files.createDirectories(storageDir);
 *         java.util.Arrays.setAll(keyStripes, ignored -> new Object());
 *     }
 *
 *     private Object stripeFor(K key) {
 *         return keyStripes[Math.floorMod(key.hashCode(), keyStripes.length)];
 *     }
 *
 *     @Override
 *     public byte[] get(K key) {
 *         synchronized (stripeFor(key)) {
 *             Path file = keyToFile.get(key);
 *             if (file == null) {
 *                 return null;
 *             }
 *             try {
 *                 return Files.readAllBytes(file);
 *             } catch (NoSuchFileException e) {
 *                 // A confirmed external deletion is a miss; remove the stale index entry too.
 *                 keyToFile.remove(key);
 *                 return null;
 *             } catch (IOException e) {
 *                 // Reporting a miss would drop the cache's metadata and strand valid bytes.
 *                 throw new UncheckedIOException(file.toString(), e);
 *             }
 *         }
 *     }
 *
 *     @Override
 *     public boolean put(K key, byte[] value) {
 *         synchronized (stripeFor(key)) {
 *             Path file = null;
 *             boolean published = false;
 *             try {
 *                 // Let the file system allocate a unique path; deriving one from key.hashCode()
 *                 // would let distinct keys with the same hash overwrite each other's data.
 *                 file = Files.createTempFile(storageDir, "offheap-", ".cache");
 *                 Files.write(file, value);
 *                 Path previous = keyToFile.put(key, file);
 *                 published = true;
 *                 if (previous != null) {
 *                     try {
 *                         Files.deleteIfExists(previous); // best-effort cleanup of superseded bytes
 *                     } catch (IOException ignored) {
 *                         // The replacement is already committed; report it as successful.
 *                     }
 *                 }
 *                 return true;
 *             } catch (IOException e) {
 *                 // The unique path was never published, so the previous mapping is unchanged.
 *                 return false;
 *             } finally {
 *                 if (!published && file != null) {
 *                     try {
 *                         Files.deleteIfExists(file); // best-effort cleanup on IOException, RuntimeException, or Error
 *                     } catch (IOException ignored) {
 *                         // No mapping points at this unique path.
 *                     }
 *                 }
 *             }
 *         }
 *     }
 *
 *     @Override
 *     public boolean remove(K key) {
 *         synchronized (stripeFor(key)) {
 *             Path file = keyToFile.get(key);
 *             if (file == null) {
 *                 return false;
 *             }
 *             try {
 *                 boolean removed = Files.deleteIfExists(file);
 *                 // Drop the index entry even if another process already deleted the file.
 *                 keyToFile.remove(key);
 *                 return removed;
 *             } catch (IOException e) {
 *                 // false means confirmed absent; an operational failure must stay distinguishable.
 *                 throw new UncheckedIOException(file.toString(), e);
 *             }
 *         }
 *     }
 * }
 * }</pre>
 *
 * @param <K> the type of keys used to identify and retrieve stored values
 * @see OffHeapCache
 * @see ForeignMemoryOffHeapCache
 */
public interface OffHeapStore<K> extends AutoCloseable {

    /**
     * Retrieves the byte array associated with the specified key.
     * Returns {@code null} only if the key is confirmed not to exist. An operational retrieval
     * failure must be reported with an unchecked exception; the owning cache interprets
     * {@code null} as a definitive miss and retires its stale entry metadata without issuing
     * a redundant {@link #remove(Object)}. A store with its own index must drop any stale
     * index entry before reporting a miss. A zero-length array represents a stored value,
     * including an empty {@code byte[]} or a {@link java.nio.ByteBuffer} at position zero.
     * Implementations may return either a defensive copy or an internally retained array. The
     * owning cache treats the returned array as store-owned and makes its own copy before exposing
     * bytes to a caller or custom deserializer. A retained array must remain stable until the
     * same key is overwritten or removed. A shared scratch buffer that another lookup can
     * overwrite is unsuitable even if the store synchronizes its own methods.
     *
     * <p><b>Thread Safety:</b>
     * Implementations of this method must be thread-safe and support concurrent
     * access from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use the same standalone store that accepted the write.
     * byte[] data = store.get("user:123");
     * if (data != null) {
     *     User user = deserialize(data);
     * }
     * }</pre>
     *
     * <p><b>Round-trip contract:</b> the returned array must contain exactly the bytes passed to
     * {@code put(key, value)}, including the original content and length. Any compression or encoding applied by
     * the implementation must be fully transparent (decoded before returning). The cache treats a
     * length mismatch between the returned array and the size it recorded at put time as data
     * corruption and fails the read with an {@link IllegalStateException} rather than a cache miss
     * (the entry stays mapped).
     *
     * @param key the key whose associated value is to be retrieved; must not be {@code null}
     * @return the stored byte array, or {@code null} if the key is confirmed not to exist
     * @throws RuntimeException if the implementation cannot read the stored bytes or determine
     *         whether {@code key} exists, for example because its storage is unavailable
     */
    @MayReturnNull
    byte[] get(K key) throws RuntimeException;

    /**
     * Stores a byte array under the specified key.
     * If a value already exists for the key, it is replaced.
     * Implementations should consider making a defensive copy of the byte array
     * to prevent external modifications, though this behavior is implementation-specific.
     * The owning cache already supplies a private array and does not modify it after this call,
     * so an implementation may retain that array when used exclusively through the cache.
     *
     * <p><b>Failure atomicity:</b> Returning {@code false} or throwing must leave any value that
     * was previously associated with {@code key} unchanged. The owning cache keeps the prior
     * entry's metadata installed across a failed replacement; a store that partially overwrites
     * the bytes before reporting failure would therefore make that metadata describe the wrong
     * payload. Implementations should write to temporary storage and atomically publish/rename
     * it, or otherwise roll back a failed replacement.
     *
     * <p><b>Thread Safety:</b>
     * Implementations of this method must be thread-safe and support concurrent
     * access from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * try (OffHeapStore<String> store = new FileBasedOffHeapStore<>(Paths.get("/tmp/cache"))) {
     *     User user = new User("John", 30);
     *     byte[] serializedData = serialize(user);
     *     if (store.put("user:123", serializedData)) {
     *         try {
     *             User restored = deserialize(store.get("user:123"));
     *         } finally {
     *             store.remove("user:123");
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param key the key with which the specified value is to be associated; must not be {@code null}
     * @param value the complete serialized value, possibly empty and always non-null
     * @return {@code true} if the value was successfully stored, {@code false} if it was not stored
     *         and any previous mapping remains unchanged
     * @throws RuntimeException if the implementation reports a failed write by throwing rather than
     *         returning {@code false}; the previous mapping and bytes must remain unchanged
     */
    boolean put(K key, byte[] value) throws RuntimeException;

    /**
     * Removes the value associated with the specified key.
     * Returns {@code true} if a value was removed or {@code false} if the key is confirmed not to
     * exist. An operational removal failure must be reported with an unchecked exception; it must
     * not be collapsed into {@code false}. It is safe to call this method for a non-existent key.
     * When retiring an entry, the owning cache logs a removal exception and drops the mapping.
     * While open, it retains the key for a retry on {@code clear()} or {@code close()}. A
     * {@code clear()} retry skips any key still owned by a newer disk mapping. During
     * {@code close()}, the cache attempts to remove current disk mappings, detaches its
     * index, then retries previously failed removals. The same key can be passed to this
     * method more than once during shutdown.
     * Keys must keep their equality, hash code and store representation throughout that period.
     *
     * <p><b>Thread Safety:</b>
     * Implementations of this method must be thread-safe and support concurrent
     * access from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * if (store.remove("user:123")) {
     *     System.out.println("User data removed from disk");
     * } else {
     *     System.out.println("User data not found");
     * }
     * }</pre>
     *
     * @param key the key whose associated value is to be removed; must not be {@code null}
     * @return {@code true} if a value was removed, {@code false} if the key is confirmed not to exist
     * @throws RuntimeException if the implementation cannot remove the stored bytes or determine
     *         whether {@code key} exists, for example because its storage is unavailable
     */
    boolean remove(K key) throws RuntimeException;

    /**
     * Releases any OS resources held by this store (file handles, memory-mapped regions, embedded
     * database connections, etc.). Called by the owning off-heap cache when the cache itself is
     * closed; may also be called directly by users (this interface extends {@link AutoCloseable},
     * so a store can be used in try-with-resources).
     *
     * <p>This {@code default} implementation does nothing, which is appropriate for stores that hold
     * no resources requiring explicit release. Implementations that open files, mmap regions, or
     * connections should override it. The owning cache attempts all other cleanup steps
     * before closing the store. An unchecked exception raised here propagates from the cache's
     * {@code close()} (or is attached as a suppressed exception when an earlier cleanup step already
     * failed). If cache construction fails after the cache's native memory was allocated, the cache
     * closes the store during its cleanup and attaches a store-close failure to the construction
     * failure as a suppressed exception. A construction failure before that point (such as an
     * invalid argument) leaves the store open and owned by the caller.
     *
     * <p>The method is expected to be idempotent (safe to call more than once). Once closed,
     * implementations that reject subsequent {@code get}/{@code put}/{@code remove} calls should
     * throw an unchecked exception (typically {@link IllegalStateException}) rather than silently
     * returning {@code null} or {@code false}.
     *
     * @throws RuntimeException if an overriding implementation fails while releasing its backing resources
     */
    @Override
    default void close() throws RuntimeException {
        // No-op by default; stores holding OS resources should override.
    }

}
