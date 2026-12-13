/*
 * Copyright (C) 2026 HaiYang Li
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

import com.landawn.abacus.annotation.Internal;

/**
 * Parameter names used in argument checks throughout this module, including
 * {@link com.landawn.abacus.util.MemcachedLock}. For example, {@code N.checkArgNotNull(key, cs.key)}
 * reports the parameter name {@code key}.
 *
 * <p>Keep each constant's name and value identical. When a parameter changes name, update
 * the validation call to use the matching constant. Other methods may still use the old name.
 *
 * <p>This class is public for cross-package access within this module and is outside the supported API.
 */
@Internal
public final class cs { // NOSONAR

    /** Parameter name {@code "action"}. */
    public static final String action = "action";
    /** Parameter name {@code "bytes"}. */
    public static final String bytes = "bytes";
    /** Parameter name {@code "cache"}. */
    public static final String cache = "cache";
    /** Parameter name {@code "capacity"}. */
    public static final String capacity = "capacity";
    /** Parameter name {@code "capacityInMB"}. */
    public static final String capacityInMB = "capacityInMB";
    /** Parameter name {@code "client"}. */
    public static final String client = "client";
    /** Parameter name {@code "clientConfig"}. */
    public static final String clientConfig = "clientConfig";
    /** Parameter name {@code "clients"}. */
    public static final String clients = "clients";
    /** Parameter name {@code "cluster"}. */
    public static final String cluster = "cluster";
    /** Parameter name {@code "connFactory"}. */
    public static final String connFactory = "connFactory";
    /** Parameter name {@code "defaultValue"}. */
    public static final String defaultValue = "defaultValue";
    /** Parameter name {@code "delta"}. */
    public static final String delta = "delta";
    /** Parameter name {@code "deserializer"}. */
    public static final String deserializer = "deserializer";
    /** Parameter name {@code "entries"}. */
    public static final String entries = "entries";
    /** Parameter name {@code "evictDelay"}. */
    public static final String evictDelay = "evictDelay";
    /** Parameter name {@code "failureMode"}. */
    public static final String failureMode = "failureMode";
    /** Parameter name {@code "function"}. */
    public static final String function = "function";
    /** Parameter name {@code "future"}. */
    public static final String future = "future";
    /** Parameter name {@code "key"}. */
    public static final String key = "key";
    /** Parameter name {@code "keyBytes"}. */
    public static final String keyBytes = "keyBytes";
    /** Parameter name {@code "keyPrefix"}. */
    public static final String keyPrefix = "keyPrefix";
    /** Parameter name {@code "keys"}. */
    public static final String keys = "keys";
    /** Parameter name {@code "kryoParser"}. */
    public static final String kryoParser = "kryoParser";
    /** Parameter name {@code "liveTime"}. */
    public static final String liveTime = "liveTime";
    /** Parameter name {@code "logger"}. */
    public static final String logger = "logger";
    /** Parameter name {@code "mappingFunction"}. */
    public static final String mappingFunction = "mappingFunction";
    /** Parameter name {@code "maxFailuresBeforeCircuitOpen"}. */
    public static final String maxFailuresBeforeCircuitOpen = "maxFailuresBeforeCircuitOpen";
    /** Parameter name {@code "maxSize"}. */
    public static final String maxSize = "maxSize";
    /** Parameter name {@code "newValue"}. */
    public static final String newValue = "newValue";
    /** Parameter name {@code "oldValue"}. */
    public static final String oldValue = "oldValue";
    /** Parameter name {@code "pool"}. */
    public static final String pool = "pool";
    /** Parameter name {@code "poolConfig"}. */
    public static final String poolConfig = "poolConfig";
    /** Parameter name {@code "remappingFunction"}. */
    public static final String remappingFunction = "remappingFunction";
    /** Parameter name {@code "retryDelay"}. */
    public static final String retryDelay = "retryDelay";
    /** Parameter name {@code "serializer"}. */
    public static final String serializer = "serializer";
    /** Parameter name {@code "serverUrl"}. */
    public static final String serverUrl = "serverUrl";
    /** Parameter name {@code "srcBytes"}. */
    public static final String srcBytes = "srcBytes";
    /** Parameter name {@code "storeSelector"}. */
    public static final String storeSelector = "storeSelector";
    /** Parameter name {@code "target"}. */
    public static final String target = "target";
    /** Parameter name {@code "testerForLoadingItemFromDiskToMemory"}. */
    public static final String testerForLoadingItemFromDiskToMemory = "testerForLoadingItemFromDiskToMemory";
    /** Parameter name {@code "timeout"}. */
    public static final String timeout = "timeout";
    /** Parameter name {@code "transcoder"}. */
    public static final String transcoder = "transcoder";
    /** Parameter name {@code "value"}. */
    public static final String value = "value";

    /**
     * Prevents instantiation of this constants holder.
     */
    private cs() {
        // Utility class for constant string values.
    }
}
