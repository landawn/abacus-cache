/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

/** Deliberately omits both members of each current/legacy compatibility pair. */
class MissingWriteNamesClient<T> extends AbstractDistributedCacheClient<T> {
    MissingWriteNamesClient() {
        this("missing.test:1");
    }

    MissingWriteNamesClient(final String url) {
        super(url);
    }

    @Override
    public T get(final String key) {
        return null;
    }

    @Override
    public long incr(final String key) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long incr(final String key, final long delta) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long decr(final String key) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long decr(final String key, final long delta) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void disconnect() {
    }
}
