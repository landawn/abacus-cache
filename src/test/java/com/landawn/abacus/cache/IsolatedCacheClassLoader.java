/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import java.io.IOException;
import java.io.InputStream;

/** Isolate the lifetime of ParserFactory's global registrations and optional-dependency checks. */
final class IsolatedCacheClassLoader extends ClassLoader {
    private final boolean includeKryo;
    private final RuntimeException kryoLookupFailure;

    IsolatedCacheClassLoader(final boolean includeKryo) {
        this(includeKryo, null);
    }

    /** Fails every Kryo lookup with an unchecked exception, as a misbehaving application class loader can. */
    IsolatedCacheClassLoader(final RuntimeException kryoLookupFailure) {
        this(false, kryoLookupFailure);
    }

    private IsolatedCacheClassLoader(final boolean includeKryo, final RuntimeException kryoLookupFailure) {
        super(IsolatedCacheClassLoader.class.getClassLoader());
        this.includeKryo = includeKryo;
        this.kryoLookupFailure = kryoLookupFailure;
    }

    @Override
    protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
        if (!includeKryo && name.startsWith("com.esotericsoftware.")) {
            if (kryoLookupFailure != null) {
                throw kryoLookupFailure;
            }
            throw new ClassNotFoundException(name);
        }
        if (!name.startsWith("com.landawn.abacus.")) {
            return super.loadClass(name, resolve);
        }
        synchronized (getClassLoadingLock(name)) {
            Class<?> type = findLoadedClass(name);
            if (type == null) {
                try (InputStream input = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                    if (input == null) {
                        throw new ClassNotFoundException(name);
                    }
                    final byte[] bytes = input.readAllBytes();
                    type = defineClass(name, bytes, 0, bytes.length, IsolatedCacheClassLoader.class.getProtectionDomain());
                } catch (final IOException e) {
                    throw new ClassNotFoundException(name, e);
                }
            }
            if (resolve) {
                resolveClass(type);
            }
            return type;
        }
    }
}
