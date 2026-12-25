/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import redis.clients.jedis.UnifiedJedis;

/** Uses the inherited codecs and routing hooks against one test-supplied connection. */
final class TestJedisClient extends AbstractJedisCacheClient<Object> {

    private final UnifiedJedis backend;

    TestJedisClient(final UnifiedJedis backend) {
        super("unit.test:6379");
        this.backend = backend;
    }

    @Override
    protected UnifiedJedis clientFor(final byte[] keyBytes) {
        return backend;
    }

    @Override
    public void flushAll() {
        assertNotShutdown();
        backend.flushAll();
    }

    @Override
    protected void closeClients() {
        backend.close();
    }
}
