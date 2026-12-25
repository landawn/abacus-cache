package com.landawn.abacus.cache;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.util.List;

import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;

final class SpyMemcachedTestSupport {
    private SpyMemcachedTestSupport() {
    }

    @SuppressWarnings("unchecked")
    static SpyMemcached<Object> clientWithDelegate(final MemcachedClient delegate) throws Exception {
        final SpyMemcached<Object> cache = mock(SpyMemcached.class, CALLS_REAL_METHODS);
        final Field clientField = SpyMemcached.class.getDeclaredField("mc");
        clientField.setAccessible(true);
        clientField.set(cache, delegate);
        final Field timeoutField = SpyMemcached.class.getDeclaredField("operationTimeoutMillis");
        timeoutField.setAccessible(true);
        timeoutField.setLong(cache, 25L);
        return cache;
    }

    /**
     * A real spymemcached client over a mocked connection that writes nothing: its futures and
     * operations are spymemcached's own, and every request stays queued for write until the test
     * completes or cancels it.
     */
    static MemcachedClient offlineClient(final MemcachedConnection connection) throws Exception {
        final MemcachedNode node = mock(MemcachedNode.class);
        return offlineClient(connection, node, node);
    }

    /** As {@link #offlineClient(MemcachedConnection)}, with key {@code "a"} on {@code nodeA} and every other key on {@code nodeB}. */
    static MemcachedClient offlineClient(final MemcachedConnection connection, final MemcachedNode nodeA, final MemcachedNode nodeB) throws Exception {
        final NodeLocator locator = mock(NodeLocator.class);
        when(nodeA.isActive()).thenReturn(true);
        when(nodeB.isActive()).thenReturn(true);
        when(locator.getPrimary(anyString())).thenAnswer(invocation -> "a".equals(invocation.getArgument(0)) ? nodeA : nodeB);
        when(connection.getLocator()).thenReturn(locator);
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public MemcachedConnection createConnection(final List<InetSocketAddress> addresses) {
                return connection; // No selector, socket, or network thread is created.
            }
        };
        return new MemcachedClient(factory, List.of(new InetSocketAddress("127.0.0.1", 11211)));
    }
}
