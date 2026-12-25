/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** Map-backed stores and injectable failures for off-heap tests. */
final class OffHeapTestStores {

    private OffHeapTestStores() {
    }

    static OffHeapStore<String> newInMemoryStore(final Map<String, byte[]> backing) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };
    }

    /** A store keyed by identity, so colliding test keys do not exercise the backing map's own hashing. */
    static OffHeapStore<Object> newIdentityStore(final Map<Object, byte[]> backing) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final Object key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                return backing.remove(key) != null;
            }
        };
    }

    /** Map-backed store whose {@code remove} throws {@code failure} (undeclared if checked) while {@code failingRemoves} is positive. */
    static OffHeapStore<String> newRemoveFailingStore(final Map<String, byte[]> backing, final AtomicInteger failingRemoves, final Throwable failure) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                if (failingRemoves.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
                    throw OffHeapTestSupport.<RuntimeException> sneakyThrow(failure);
                }

                return backing.remove(key) != null;
            }
        };
    }

    /** An Error a store throws; {@code free} lets it propagate, unlike a store Exception. */
    static final class StoreError extends Error {
        private static final long serialVersionUID = 1L;

        StoreError(final String message) {
            super(message);
        }
    }
}
