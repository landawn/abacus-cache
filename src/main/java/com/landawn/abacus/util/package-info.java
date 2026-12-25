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

/**
 * Cache-backed coordination utilities that build on the clients in
 * {@link com.landawn.abacus.cache}.
 *
 * <p>This package extends the {@code com.landawn.abacus.util} namespace of {@code abacus-common}
 * with the pieces that need a cache backend; the core utilities of that namespace, and the library's
 * API naming conventions, are documented in {@code abacus-common}. It currently holds a single
 * class:
 *
 * <ul>
 * <li>{@link com.landawn.abacus.util.MemcachedLock} provides a cross-JVM lease built on Memcached's atomic
 *     {@code add} operation, using {@link com.landawn.abacus.cache.SpyMemcached} as its client. Each
 *     lock is an expiring lease: the TTL bounds how long a crashed holder can block others, and
 *     acquisition submits one atomic add without polling for the current holder to release.
 *     The call still blocks for queue admission and the server response. If the primary is
 *     unavailable, the request waits for reconnection or timeout on that same server.</li>
 * </ul>
 *
 * <p><b>&#9888;&#65039; Lease safety.</b> {@code MemcachedLock} provides advisory coordination.
 * A lost acquisition reply leaves the outcome unknown. Skip the protected work and let any
 * acquired lease expire because release deletes the key without proving ownership. Early
 * eviction, restart, failover, a global flush, a holder pausing past the TTL, or changing the
 * server list or its order while leases are held can all put two clients in the critical section
 * at once. This can be acceptable for deduplicating work or damping stampedes. Choose a lock
 * service with fencing tokens and atomic conditional release where overlap could corrupt data.
 *
 * <p>Lock keys share the underlying Memcached keyspace with ordinary cache entries and
 * native counters. The default key mapping adds no namespace. Pass a dedicated key prefix to
 * {@link com.landawn.abacus.util.MemcachedLock#MemcachedLock(String, String)} (or override
 * {@code MemcachedLock.toKey(Object)}) when other cache data uses the same servers.
 * Serialized metadata can coincidentally look like decimal digits, allowing a counter command
 * to overwrite it. Conversely, releasing a lease deletes any entry under the lease key. All
 * participants coordinating the same target must use the same mapping and server order.
 * {@link com.landawn.abacus.util.MemcachedLock#isLocked(Object) isLocked} transfers the stored
 * bytes without decoding the metadata. Its result can change before the next operation.
 * Use {@link com.landawn.abacus.util.MemcachedLock#tryLock(Object, long) tryLock} directly to
 * attempt acquisition without a separate presence check. A lease without metadata
 * uses an empty byte array as its marker. {@link com.landawn.abacus.util.MemcachedLock#get(Object)}
 * returns {@code null} for both this marker and a missing lease when participants share the same
 * transcoder family (mixing Kryo and Java serialization can cause {@code get(Object)} to fail to
 * decode or fail to normalize to {@code null} even on a value-less lease).
 *
 * <p>{@code abacus-common} and spymemcached ({@code net.spy:spymemcached}) are {@code provided}-scope
 * dependencies of this library, so both must be on your runtime classpath. Kryo
 * ({@code com.esotericsoftware:kryo}, also {@code provided}) is optional. When present and able to
 * initialize (on current JDKs this needs {@code --add-opens=java.base/java.io=ALL-UNNAMED}), it encodes
 * lock values. Otherwise spymemcached's default transcoder handles common scalar types and uses
 * Java serialization for other objects, which must implement {@link java.io.Serializable}.
 * Participants that read each other's metadata must use compatible encodings. During upgrades,
 * keep the same lock keys until all existing leases have ended. Switching namespaces earlier
 * would let old and new clients acquire separate leases for the same target.
 *
 * @see com.landawn.abacus.util.MemcachedLock
 * @see com.landawn.abacus.cache.SpyMemcached
 */
package com.landawn.abacus.util;
